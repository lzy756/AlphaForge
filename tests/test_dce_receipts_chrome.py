"""Unit tests for scripts/dce_receipts_chrome.py."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT_DIR / "scripts"
SRC_DIR = ROOT_DIR / "src"
for p in (str(SCRIPTS_DIR), str(SRC_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import dce_receipts_chrome as dce  # noqa: E402
from alphaforge.data.schemas import WAREHOUSE_RECEIPTS_PK, WAREHOUSE_RECEIPTS_SCHEMA  # noqa: E402


def _make_sample_payload(trade_date: str = "20261225") -> dict:
    """Build a realistic official DCE payload with group (whType=1/2), sub-zone (whType=3),
    official reported zero variety, non-universe variety (fb), and grand total.
    """
    return {
        "success": True,
        "code": 200,
        "msg": "操作成功",
        "data": {
            "entityList": [
                # Variety 'a': group header (whType=1, qty=150) + two children (whType=2, variety=None) + standalone (qty=50)
                {
                    "varietyOrder": "a",
                    "groupCodeOrder": "002",
                    "whCodeOrder": "002",
                    "whType": "1",
                    "variety": "豆一",
                    "genDate": trade_date,
                    "whAbbr": "中粮贸易",
                    "lastWbillQty": 140,
                    "wbillQty": 150,
                    "diff": 10,
                },
                {
                    "varietyOrder": "a",
                    "groupCodeOrder": "002",
                    "whCodeOrder": "002_896",
                    "whType": "2",
                    "variety": None,
                    "genDate": trade_date,
                    "whAbbr": "分库1",
                    "lastWbillQty": 90,
                    "wbillQty": 100,
                    "diff": 10,
                },
                {
                    "varietyOrder": "a",
                    "groupCodeOrder": "002",
                    "whCodeOrder": "002_897",
                    "whType": "2",
                    "variety": None,
                    "genDate": trade_date,
                    "whAbbr": "分库2",
                    "lastWbillQty": 50,
                    "wbillQty": 50,
                    "diff": 0,
                },
                {
                    "varietyOrder": "a",
                    "groupCodeOrder": None,
                    "whCodeOrder": "_357",
                    "whType": "2",
                    "variety": "豆一",
                    "genDate": trade_date,
                    "whAbbr": "源发物流",
                    "lastWbillQty": 50,
                    "wbillQty": 50,
                    "diff": 0,
                },
                {
                    "varietyOrder": "a",
                    "groupCodeOrder": None,
                    "whCodeOrder": None,
                    "whType": "2",
                    "variety": "豆一小计",
                    "genDate": trade_date,
                    "whAbbr": None,
                    "lastWbillQty": 190,
                    "wbillQty": 200,
                    "diff": 10,
                },
                # Variety 'c': standalone warehouse + sub-zone (whType=3, variety=None)
                {
                    "varietyOrder": "c",
                    "groupCodeOrder": None,
                    "whCodeOrder": "_25",
                    "whType": "2",
                    "variety": "玉米",
                    "genDate": trade_date,
                    "whAbbr": "北良港",
                    "lastWbillQty": 500,
                    "wbillQty": 480,
                    "diff": -20,
                },
                {
                    "varietyOrder": "c",
                    "groupCodeOrder": None,
                    "whCodeOrder": "_25_25000",
                    "whType": "3",
                    "variety": None,
                    "genDate": trade_date,
                    "whAbbr": "北良港主库区",
                    "lastWbillQty": 500,
                    "wbillQty": 480,
                    "diff": -20,
                },
                {
                    "varietyOrder": "c",
                    "groupCodeOrder": None,
                    "whCodeOrder": None,
                    "whType": "2",
                    "variety": "玉米小计",
                    "genDate": trade_date,
                    "whAbbr": None,
                    "lastWbillQty": 500,
                    "wbillQty": 480,
                    "diff": -20,
                },
                # Variety 'jm': officially reported zero on cancellation day
                {
                    "varietyOrder": "jm",
                    "groupCodeOrder": None,
                    "whCodeOrder": "_99",
                    "whType": "2",
                    "variety": "焦煤",
                    "genDate": trade_date,
                    "whAbbr": "焦煤库",
                    "lastWbillQty": 100,
                    "wbillQty": 0,
                    "diff": -100,
                },
                {
                    "varietyOrder": "jm",
                    "groupCodeOrder": None,
                    "whCodeOrder": None,
                    "whType": "2",
                    "variety": "焦煤小计",
                    "genDate": trade_date,
                    "whAbbr": None,
                    "lastWbillQty": 100,
                    "wbillQty": 0,
                    "diff": -100,
                },
                # Non-universe DCE variety 'fb' (fiberboard)
                {
                    "varietyOrder": "fb",
                    "groupCodeOrder": None,
                    "whCodeOrder": "_88",
                    "whType": "2",
                    "variety": "纤维板",
                    "genDate": trade_date,
                    "whAbbr": "纤维板库",
                    "lastWbillQty": 10,
                    "wbillQty": 12,
                    "diff": 2,
                },
                {
                    "varietyOrder": "fb",
                    "groupCodeOrder": None,
                    "whCodeOrder": None,
                    "whType": "2",
                    "variety": "纤维板小计",
                    "genDate": trade_date,
                    "whAbbr": None,
                    "lastWbillQty": 10,
                    "wbillQty": 12,
                    "diff": 2,
                },
                # Grand total across all varieties (200 + 480 + 0 + 12 = 692, diff = 10 - 20 - 100 + 2 = -108)
                {
                    "varietyOrder": None,
                    "groupCodeOrder": None,
                    "whCodeOrder": None,
                    "whType": "2",
                    "variety": "总计",
                    "genDate": trade_date,
                    "whAbbr": None,
                    "lastWbillQty": 800,
                    "wbillQty": 692,
                    "diff": -108,
                },
            ]
        },
    }


def test_load_dce_universe_has_19_symbols() -> None:
    u = dce.load_dce_universe()
    assert len(u) == 19
    assert {"i", "jm", "j", "v", "l", "pp", "eg", "eb", "bz", "pg", "a", "b", "m", "y", "p", "c", "cs", "jd", "lh"} == set(u.keys())


def test_parse_valid_payload_no_double_counting_and_preserves_official_zero() -> None:
    u = dce.load_dce_universe()
    rows, audit = dce.parse_and_verify_dce_day("20261225", _make_sample_payload("20261225"), u)

    assert audit["status"] == "ok"
    assert audit["n_subtotals"] == 4
    assert audit["n_universe_rows"] == 3
    assert audit["unmapped_varieties"] == ["fb"]
    assert audit["grand_total_qty"] == 692
    assert audit["grand_total_diff"] == -108

    by_sym = {r["symbol"]: r for r in rows}
    assert set(by_sym.keys()) == {"a", "c", "jm"}
    # Omitted universe symbols (e.g. 'm', 'i') must NOT be synthesized as 0
    assert "m" not in by_sym
    assert by_sym["a"]["warehouse_receipt"] == 200.0
    assert by_sym["a"]["receipt_chg"] == 10.0
    assert by_sym["c"]["warehouse_receipt"] == 480.0
    assert by_sym["c"]["receipt_chg"] == -20.0
    assert by_sym["jm"]["warehouse_receipt"] == 0.0
    assert by_sym["jm"]["receipt_chg"] == -100.0
    assert by_sym["a"]["available_at"] == pd.Timestamp("2026-12-25 18:00:00")
    assert by_sym["a"]["source"] == dce.SOURCE_NAME


def test_parse_rejects_wrong_date() -> None:
    u = dce.load_dce_universe()
    payload = _make_sample_payload("20261224")
    with pytest.raises(ValueError, match="Mismatched genDate"):
        dce.parse_and_verify_dce_day("20261225", payload, u)


def test_parse_rejects_unsuccessful_payload() -> None:
    u = dce.load_dce_universe()
    with pytest.raises(ValueError, match="Unsuccessful"):
        dce.parse_and_verify_dce_day("20261225", {"success": False, "code": 500, "data": {}}, u)


def test_parse_rejects_subtotal_diff_mismatch() -> None:
    u = dce.load_dce_universe()
    payload = _make_sample_payload("20261225")
    for rec in payload["data"]["entityList"]:
        if rec.get("variety") == "豆一小计":
            rec["diff"] = 999
    with pytest.raises(ValueError, match="Subtotal diff mismatch"):
        dce.parse_and_verify_dce_day("20261225", payload, u)


def test_parse_rejects_top_level_vs_subtotal_mismatch() -> None:
    u = dce.load_dce_universe()
    payload = _make_sample_payload("20261225")
    for rec in payload["data"]["entityList"]:
        if rec.get("whAbbr") == "源发物流":
            rec["wbillQty"] = 51
    with pytest.raises(ValueError, match="Top-level warehouse sum mismatch"):
        dce.parse_and_verify_dce_day("20261225", payload, u)


def test_parse_rejects_grand_total_mismatch() -> None:
    u = dce.load_dce_universe()
    payload = _make_sample_payload("20261225")
    payload["data"]["entityList"][-1]["wbillQty"] = 99999
    with pytest.raises(ValueError, match="Grand total mismatch"):
        dce.parse_and_verify_dce_day("20261225", payload, u)


def test_parse_empty_entity_list() -> None:
    u = dce.load_dce_universe()
    rows, audit = dce.parse_and_verify_dce_day(
        "20261225",
        {"success": True, "code": 200, "data": {"entityList": []}},
        u,
    )
    assert rows == []
    assert audit["status"] == "empty_entity_list"


def test_build_parquet_and_audit_schema_and_end_to_end(tmp_path: Path) -> None:
    u = dce.load_dce_universe()
    cache_dir = tmp_path / "cache"
    out_dir = tmp_path / "out"
    cache_dir.mkdir()

    # Day 1: valid payload
    (cache_dir / "20261224.json").write_text(
        json.dumps(_make_sample_payload("20261224"), ensure_ascii=False),
        encoding="utf-8",
    )
    # Day 2: empty entityList
    (cache_dir / "20261225.json").write_text(
        json.dumps({"success": True, "code": 200, "data": {"entityList": []}}, ensure_ascii=False),
        encoding="utf-8",
    )

    df, audit = dce.build_parquet_and_audit(
        cache_dir=cache_dir,
        out_dir=out_dir,
        target_dates=["20261224", "20261225"],
        dce_universe=u,
    )

    parquet_path = out_dir / "warehouse_receipts.parquet"
    assert parquet_path.exists()
    assert (out_dir / "audit_report.json").exists()

    reloaded = pd.read_parquet(parquet_path)
    assert list(reloaded.columns) == list(WAREHOUSE_RECEIPTS_SCHEMA.keys())
    for col, expected_dtype in WAREHOUSE_RECEIPTS_SCHEMA.items():
        assert str(reloaded[col].dtype) == expected_dtype
    assert len(reloaded) == 3
    assert not reloaded.duplicated(WAREHOUSE_RECEIPTS_PK).any()
    assert audit["cache_coverage"]["n_verified_nonempty_days"] == 1
    assert audit["cache_coverage"]["n_empty_entity_list_days"] == 1
    assert audit["cache_coverage"]["n_failed_validation_days"] == 0
    assert audit["output_parquet"]["n_official_zeros"] == 1
    assert audit["unmapped_non_universe_dce_varieties"] == {"fb": 1}
    # Check omitted days tracking for an absent symbol ('m') across 2 valid cached days
    assert audit["per_symbol"]["m"]["reported_rows"] == 0
    assert audit["per_symbol"]["m"]["omitted_days_within_cached"] == 2


def test_real_cached_samples_if_present() -> None:
    """Validate real official DCE JSON samples captured during audit if present."""
    sample_dir = ROOT_DIR / "logs" / "team-alt-1227" / "dce" / "samples"
    if not sample_dir.exists():
        pytest.skip("No scratch samples directory present")
    files = sorted(sample_dir.glob("*.json"))
    if not files:
        pytest.skip("No scratch sample files present")
    u = dce.load_dce_universe()
    for p in files:
        payload = json.loads(p.read_text(encoding="utf-8"))
        rows, audit = dce.parse_and_verify_dce_day(p.stem, payload, u)
        assert audit["status"] == "ok"
        assert len(rows) > 0
