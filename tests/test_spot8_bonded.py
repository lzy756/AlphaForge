"""Focused tests for scripts/spot8_bonded.py (Step C: INE sc, lu, nr)."""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import openpyxl
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import spot8_bonded as mod  # noqa: E402


def test_lookup_fx_never_looks_ahead() -> None:
    dates = ["2026-12-22", "2026-12-24", "2026-12-25"]
    vals = [7.10, 7.20, 7.30]
    assert mod.lookup_fx_on_or_before(dates, vals, "2026-12-21") == (None, "")
    assert mod.lookup_fx_on_or_before(dates, vals, "2026-12-22") == (7.10, "2026-12-22")
    assert mod.lookup_fx_on_or_before(dates, vals, "2026-12-23") == (7.10, "2026-12-22")
    assert mod.lookup_fx_on_or_before(dates, vals, "2026-12-25") == (7.30, "2026-12-25")


def test_audit_zme_excludes_lu_settlement_plus_differential() -> None:
    payload = {
        "websaveList": [
            {"name": "低硫燃料油活跃合约结算参考价", "value": "4397", "getdate": "2026-12-25"},
        ],
        "zsjgsdl": [
            {"stsbj": "856", "zsjg": "5253", "fbrq": "2026-12-25 16:12:15"},
        ],
        "zsjgsdlList": [
            {"stsbj": "352", "zsjg": "4456", "fbrq": "2023-01-03 15:59:00"},
            {"stsbj": "856", "zsjg": "5253", "fbrq": "2026-12-25 16:12:15"},
        ],
        "zsjgbdlList": [
            {"stsbj": "372", "zsjg": "4769", "fbrq": "2026-12-25 16:12:12"},
        ],
    }
    res = mod.audit_zme_webshow_excluded(payload, "data/raw/rolling/spot8/bonded/cache/zme_webshow.json")
    assert res["status"] == "excluded_not_emitted"
    assert res["emitted_quotes_rows"] == 0
    assert res["emitted_reference_rows"] == 0
    assert res["cached_offer_rows_in_window"] == 2
    assert res["cached_offer_rows_with_stsbj"] == 2
    fv = res["formula_verification"]
    assert fv["lu_settlement_ref"] == 4397.0
    assert fv["stsbj_differential"] == 856.0
    assert fv["zsjg_offer"] == 5253.0
    assert fv["equals_lu_settlement_plus_differential"] is True


def test_parse_zme_lu_spreads_both_sides_cutoff_and_reference() -> None:
    payload = {
        "zsjgbdlList": [
            {"stsbj": "200", "zsjg": "4000", "fbrq": "2026-12-22 15:00:00"},  # ref 3800
            {"stsbj": "338", "zsjg": "4894", "fbrq": "2026-12-24 15:59:00"},  # ref 4556
            {"stsbj": "372", "zsjg": "4769", "fbrq": "2026-12-25 16:12:12"},  # ref 4397
            {"stsbj": "21", "zsjg": "3798", "fbrq": "2025-02-28 18:29:42"},  # after cutoff
            {"stsbj": "10", "zsjg": "3000", "fbrq": "2020-01-02 15:00:00"},  # before listing
            {"stsbj": "10", "zsjg": "3000", "fbrq": "2026-12-21 15:00:00"},  # not in real_returns
        ],
        "zsjgsdlList": [
            {"stsbj": "100", "zsjg": "4100", "fbrq": "2026-12-22 15:00:00"},  # ref 4000 mismatch
            {"stsbj": "703", "zsjg": "5259", "fbrq": "2026-12-24 15:59:00"},  # ref 4556
            {"stsbj": "856", "zsjg": "5253", "fbrq": "2026-12-25 16:12:15"},  # ref 4397
            {"stsbj": "126", "zsjg": "3903", "fbrq": "2025-02-28 19:00:51"},  # after cutoff
        ],
    }
    valid_dates = {"2026-12-22", "2026-12-24", "2026-12-25"}
    rows, stats = mod.parse_zme_lu_spreads(
        payload, "evidence/zme.json", valid_dates
    )
    assert len(rows) == 6
    assert stats["rows_emitted"] == 6
    assert stats["bid_rows"] == 3
    assert stats["ask_rows"] == 3
    assert stats["excluded_after_cutoff_rows"] == 2
    assert stats["excluded_out_of_window_rows"] == 1
    assert stats["excluded_not_in_real_returns_rows"] == 1
    assert stats["dates_with_both_sides"] == 3
    assert stats["dates_with_unambiguous_reference"] == 2
    assert stats["dates_with_mismatched_or_missing_reference"] == ["2026-12-22"]
    assert stats["emitted_quotes_rows"] == 0
    assert stats["emitted_reference_rows"] == 0
    for row in rows:
        assert row["symbol"] == "lu"
        assert row["side"] in {"bid", "ask"}
        assert row["unit"] == "CNY/t"
        assert row["location"] == "舟山"
        assert row["formula_url"] == "https://obor.nea.gov.cn/detail2/17755.html"
        assert row["evidence"] == "evidence/zme.json"
        assert mod.is_valid_timestamp_on_date(row["published_at"], row["trade_date"])
        assert row["fbrq"] == row["published_at"]
    by_day_side = {(r["trade_date"], r["side"]): r for r in rows}
    r24_bid = by_day_side[("2026-12-24", "bid")]
    r24_ask = by_day_side[("2026-12-24", "ask")]
    assert r24_bid["reference_settlement"] == "4556.00"
    assert r24_ask["reference_settlement"] == "4556.00"
    assert r24_bid["ref_settlement_unambiguous"] == "true"
    assert float(r24_bid["price"]) - float(r24_bid["differential"]) == 4556.0
    r22_bid = by_day_side[("2026-12-22", "bid")]
    assert r22_bid["reference_settlement"] == ""
    assert r22_bid["ref_settlement_unambiguous"] == "false"


def test_fetch_or_load_cache_zme_endpoint_when_missing(tmp_path: Path, monkeypatch) -> None:
    calls: list[dict] = []

    def fake_fetch(url: str, data=None, extra_headers=None, timeout: float = 25.0) -> bytes:
        calls.append({"url": url, "data": data, "headers": dict(extra_headers or {})})
        return b'{"ok": true}'

    monkeypatch.setattr(mod, "http_fetch_bytes", fake_fetch)
    cache = tmp_path / "zme_webshow.json"
    with pytest.raises(FileNotFoundError):
        mod.fetch_or_load_cache(cache, mod.ZME_API_URL, parse_only=True)
    raw = mod.fetch_or_load_cache(
        cache,
        mod.ZME_API_URL,
        extra_headers={"Referer": mod.ZME_REFERER_URL},
        parse_only=False,
    )
    assert raw == b'{"ok": true}'
    assert cache.read_bytes() == b'{"ok": true}'
    assert calls == [
        {
            "url": mod.ZME_API_URL,
            "data": None,
            "headers": {"Referer": mod.ZME_REFERER_URL},
        }
    ]


def test_parse_shpgx_bunker_reference_only_and_no_invented_timestamp() -> None:
    l2 = {"time": "2026-12-24,2026-12-25", "pr1": "5280,5300", "pr3": "5286,5307"}
    l3 = {"time": "2026-12-24,2026-12-25", "pr1": "724,903", "pr3": "730,910"}
    refs, stats = mod.parse_shpgx_bunker(
        l2, "data/raw/rolling/spot8/bonded/cache/shpgx_bunker_list2.json", list3_payload=l3
    )
    assert stats["shpgx_dates"] == 2
    assert len(refs) == 4
    assert stats["latest_formula_check"]["implied_lu_settlement"] == 4397.0
    for row in refs:
        assert row["symbol"] == "lu"
        assert row["published_at"] == ""
        assert "lu_futures_settlement_plus_differential" in row["exclusion_reason"]
        assert row["onshore_or_bonded"] == "bonded"


def test_parse_moeaea_dubai_and_cif_monthly() -> None:
    fx_dates = ["2026-10-30", "2026-12-24"]
    fx_vals = [7.10, 7.20]

    dubai_payload = {
        "data": {
            "crudeoil": [
                {"SurDate": "2026/12/24", "Dubit": 82.15, "WestT": 83.18, "Burant": 90.11},
                {"SurDate": "2018/03/25", "Dubit": 66.00},  # before SC listing date
            ]
        }
    }
    dubai_refs, dubai_stats = mod.parse_moeaea_dubai_daily(
        dubai_payload, "evidence/dubai.json", fx_dates, fx_vals
    )
    assert dubai_stats["moeaea_dubai_rows"] == 1
    assert dubai_refs[0]["symbol"] == "sc"
    assert dubai_refs[0]["raw_price"] == "82.15"
    assert dubai_refs[0]["fx_usdcny"] == "7.2000"
    assert dubai_refs[0]["converted_cny_price"] == f"{82.15 * 7.20:.2f}"
    assert dubai_refs[0]["published_at"] == ""

    cif_payload = {
        "data": {
            "crudeoil": [
                {"SurDate": "2026/10", "Quantity": 23340.905, "CIFtotal": 2858582.55, "UnitUSD": 122.471},
                {"SurDate": "2018/02", "UnitUSD": 63.0},  # before SC listing month
            ]
        }
    }
    cif_refs, cif_stats = mod.parse_moeaea_cif_monthly(
        cif_payload, "evidence/cif.json", fx_dates, fx_vals
    )
    assert cif_stats["moeaea_cif_monthly_rows"] == 1
    assert cif_refs[0]["trade_date"] == "2026-10-31"
    assert cif_refs[0]["raw_price"] == "122.47"
    assert cif_refs[0]["fx_date"] == "2026-10-30"
    assert cif_refs[0]["converted_cny_price"] == f"{122.471 * 7.10:.2f}"


def test_parse_cria_article_html_year_crossing() -> None:
    html = """
    <html><head><title>橡胶上下游产品市场价格信息(12月28日~1月3日)-中国橡胶工业协会</title></head>
    <body>
      <div>发布时间：2026/01/05</div>
      <table>
        <tr><td>干胶</td><td>STR20 MIX</td><td>青岛保税区</td><td>19222</td><td>19300</td><td>19050</td></tr>
        <tr><td>干胶</td><td>SCRWF</td><td>上海</td><td>20070</td><td>20150</td><td>19900</td></tr>
      </table>
    </body></html>
    """
    row = mod.parse_cria_article_html(html, "https://www.cria.org.cn/a/123", "evidence/cria.html")
    assert row is not None
    assert row["symbol"] == "nr"
    assert row["period_start"] == "2025-12-28"
    assert row["period_end"] == "2026-01-03"
    assert row["trade_date"] == "2026-01-03"
    assert row["published_at"] == "2026-01-05"
    assert row["raw_price"] == "19222.00"
    assert row["onshore_or_bonded"] == "bonded_zone_rmb_tax_inclusive"


def test_parse_shpgx_crude_index_page() -> None:
    html = """
    <html><body>
      <a href="/html/xyzx/20260107/9999.html">
        12月29日-1月4日中国原油综合进口到岸价格指数为118.45点
      </a>
    </body></html>
    """
    rows = mod.parse_shpgx_crude_index_page(html, "https://www.shpgx.com/html/xyzx/index.html", "evidence/xyzx.html")
    assert len(rows) == 1
    assert rows[0]["symbol"] == "sc"
    assert rows[0]["period_start"] == "2025-12-29"
    assert rows[0]["period_end"] == "2026-01-04"
    assert rows[0]["published_at"] == "2026-01-07"
    assert rows[0]["raw_price"] == "118.45"
    assert rows[0]["currency"] == "INDEX"


def test_parse_worldbank_pinksheet_synthetic(tmp_path: Path) -> None:
    xlsx = tmp_path / "wb.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Monthly Prices"
    ws.append(["Title"])
    ws.append(["Sub"])
    ws.append(["Unit"])
    ws.append(["Code"])
    ws.append(["Month", "Crude oil, Dubai", "Rubber, TSR20 **"])
    ws.append(["", "$/bbl", "$/kg"])
    ws.append(["2026M10", 110.5, 1.95])
    wb.save(xlsx)

    refs, stats = mod.parse_worldbank_pinksheet(
        xlsx, "evidence/wb.xlsx", ["2026-10-30"], [7.10]
    )
    assert stats == {"worldbank_nr_months": 1, "worldbank_sc_months": 1}
    by_sym = {r["symbol"]: r for r in refs}
    assert by_sym["sc"]["raw_price"] == "110.50"
    assert by_sym["sc"]["converted_cny_price"] == f"{110.5 * 7.10:.2f}"
    assert by_sym["nr"]["raw_price"] == "1.9500"
    assert by_sym["nr"]["converted_cny_price"] == f"{1950.0 * 7.10:.2f}"


def test_actual_bonded_outputs_integrity_and_policy() -> None:
    out_dir = mod.DEFAULT_OUT_DIR
    quotes_path = out_dir / "quotes.csv"
    refs_path = out_dir / "references.csv"
    spreads_path = out_dir / "lu_spreads.csv"
    audit_path = out_dir / "audit.json"
    if not (
        quotes_path.exists()
        and refs_path.exists()
        and spreads_path.exists()
        and audit_path.exists()
    ):
        pytest.skip("bonded outputs not generated yet")

    # 1. quotes.csv schema and strict policy (no LU settlement+diff, no coastal duplication)
    with quotes_path.open("r", encoding="utf-8", newline="") as fh:
        q_reader = csv.DictReader(fh)
        assert q_reader.fieldnames == mod.QUOTES_FIELDS
        q_rows = list(q_reader)
    for row in q_rows:
        assert "zme" not in row["source"].lower()
        assert "shpgx" not in row["source"].lower()
        assert row["symbol"] != "lu"
        assert mod.is_valid_timestamp_on_date(row["published_at"], row["trade_date"])
        assert (PROJECT_ROOT / row["evidence"]).exists()

    # 2. references.csv schema, uniqueness, non-empty provenance, and evidence existence
    with refs_path.open("r", encoding="utf-8", newline="") as fh:
        r_reader = csv.DictReader(fh)
        assert r_reader.fieldnames == mod.REFERENCES_FIELDS
        r_rows = list(r_reader)
    assert len(r_rows) == 4504
    seen_keys: set[tuple[str, str, str]] = set()
    symbols_seen: set[str] = set()
    evidence_checked: set[str] = set()
    for row in r_rows:
        assert row["symbol"] in {"sc", "lu", "nr"}
        symbols_seen.add(row["symbol"])
        assert "zme" not in row["ref_series"].lower()
        key = (row["symbol"], row["ref_series"], row["trade_date"])
        assert key not in seen_keys, f"duplicate reference key: {key}"
        seen_keys.add(key)
        assert float(row["raw_price"]) > 0
        assert row["exclusion_reason"].strip() != ""
        assert row["onshore_or_bonded"].strip() != ""
        assert row["trade_terms"].strip() != ""
        assert row["freight_tax"].strip() != ""
        ev = row["evidence"]
        if ev not in evidence_checked:
            assert (PROJECT_ROOT / ev).exists(), f"missing evidence file: {ev}"
            evidence_checked.add(ev)
    assert symbols_seen == {"sc", "lu", "nr"}

    # 3. lu_spreads.csv: ZME bid/ask settlement+differential basis spreads only
    with spreads_path.open("r", encoding="utf-8", newline="") as fh:
        s_reader = csv.DictReader(fh)
        assert s_reader.fieldnames == mod.LU_SPREADS_FIELDS
        s_rows = list(s_reader)
    assert len(s_rows) > 0
    valid_lu_dates = mod.load_lu_trade_dates()
    assert valid_lu_dates
    for row in s_rows:
        assert row["symbol"] == "lu"
        assert row["side"] in {"bid", "ask"}
        assert row["trade_date"] in valid_lu_dates
        assert row["fbrq"] == row["published_at"]
        assert mod.is_valid_timestamp_on_date(row["published_at"], row["trade_date"])
        assert row["unit"] == "CNY/t"
        assert row["location"] == "舟山"
        assert row["formula_url"] == "https://obor.nea.gov.cn/detail2/17755.html"
        assert row["evidence"] == "data/raw/rolling/spot8/bonded/cache/zme_webshow.json"
        assert (PROJECT_ROOT / row["evidence"]).exists()
        assert row["ref_settlement_unambiguous"] == "true"
        assert row["reference_settlement"] != ""
        assert abs(
            float(row["price"])
            - float(row["differential"])
            - float(row["reference_settlement"])
        ) < 1e-6

    # 4. audit.json verifies ZME exclusion from spot & SHPGX formula
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    assert audit["policy"]["lu_settlement_plus_differential_accepted"] is False
    assert audit["policy"]["lu_settlement_plus_differential_emitted_to_lu_spreads"] is True
    assert audit["policy"]["repeat_coastal_data"] is False
    assert audit["summary"]["quotes_total_rows"] == len(q_rows)
    assert audit["summary"]["references_total_rows"] == len(r_rows)
    assert audit["summary"]["references_total_rows"] == 4504
    assert audit["summary"]["lu_spreads_total_rows"] == len(s_rows)
    assert audit["summary"]["lu_spreads_by_side"] == {
        "bid": sum(1 for r in s_rows if r["side"] == "bid"),
        "ask": sum(1 for r in s_rows if r["side"] == "ask"),
    }
    if "zme_zhoushan_lsfo_excluded" in audit["sources"]:
        zme_info = audit["sources"]["zme_zhoushan_lsfo_excluded"]
        assert zme_info["emitted_quotes_rows"] == 0
        assert zme_info["emitted_reference_rows"] == 0
        assert zme_info["formula_verification"]["equals_lu_settlement_plus_differential"] is True
    xcheck = audit["summary"]["lu_spreads_unified_buyer_crosscheck"]
    if xcheck.get("matched_trade_dates"):
        assert xcheck["all_matched"] is True
