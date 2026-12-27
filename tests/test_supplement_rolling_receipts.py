"""Tests for non-DCE rolling warehouse-receipt backfill (step D)."""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import supplement_rolling_receipts as srr  # noqa: E402
from alphaforge.config import load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    WAREHOUSE_RECEIPTS_SCHEMA,
    enforce_schema,
)


def _gfex_payload(day: str, data: list[dict]) -> dict:
    return {
        "code": "0",
        "msg": "接口访问成功！",
        "param": {"gen_date": [day]},
        "data": data,
        "time": 0,
    }


def _gfex_row(order: str, variety: str, wh: str, qty, diff) -> dict:
    return {
        "varietyOrder": order,
        "variety": variety,
        "whAbbr": wh,
        "lastWbillQty": qty,
        "wbillQty": qty,
        "diff": diff,
        "trademarkName": "",
    }


def test_parse_gfex_payload_valid_and_official_zero():
    day = pd.Timestamp("2026-12-25")
    payload = _gfex_payload(
        "20261225",
        [
            _gfex_row("", "总计", "", 9, -1),
            _gfex_row("si", "工业硅", "A", 4, -1),
            _gfex_row("si", "工业硅", "B", 5, 0),
            _gfex_row("si", "工业硅小计", "", 9, -1),
            _gfex_row("ps", "多晶硅", "C", 0, 0),
            _gfex_row("ps", "多晶硅小计", "", 0, 0),
        ],
    )
    rows, issues = srr.parse_gfex_payload(day, payload)
    assert issues == []
    by_sym = {row["symbol"]: row for row in rows}
    assert set(by_sym) == {"si", "ps"}  # lc absent -> no row, not zero
    assert by_sym["si"]["warehouse_receipt"] == 9.0
    assert by_sym["si"]["receipt_chg"] == -1.0
    assert by_sym["ps"]["warehouse_receipt"] == 0.0  # explicitly reported zero kept
    assert by_sym["ps"]["receipt_chg"] == 0.0
    assert by_sym["si"]["available_at"] == pd.Timestamp("2026-12-25 18:00:00")
    assert by_sym["si"]["source"] == "gfex_official_wbill"
    assert by_sym["si"]["raw_symbol"] == "si"
    assert by_sym["si"]["_audit"]["scope"] == "gfex_2024_plus"


def test_parse_gfex_rejects_wrong_date_and_bad_shape():
    day = pd.Timestamp("2026-12-25")
    wrong = _gfex_payload("20261224", [])
    with pytest.raises(ValueError, match="wrong date"):
        srr.parse_gfex_payload(day, wrong)

    bad_code = _gfex_payload("20261225", [])
    bad_code["code"] = "1"
    with pytest.raises(ValueError, match="code"):
        srr.parse_gfex_payload(day, bad_code)

    missing_data = {"code": "0", "msg": "ok", "param": {"gen_date": ["20261225"]}}
    with pytest.raises(ValueError, match="data"):
        srr.parse_gfex_payload(day, missing_data)


def test_gfex_validation_rejects_mismatch_null_and_duplicate_without_zero_fill():
    day = pd.Timestamp("2026-12-25")

    mismatch = _gfex_payload(
        "20261225",
        [
            _gfex_row("si", "工业硅", "A", 4, 0),
            _gfex_row("si", "工业硅", "B", 5, 0),
            _gfex_row("si", "工业硅小计", "", 10, 0),
        ],
    )
    rows, issues = srr.parse_gfex_payload(day, mismatch)
    assert rows == []
    assert any(i["code"] == "subtotal_detail_mismatch" for i in issues)

    null_subtotal = _gfex_payload(
        "20261225",
        [
            _gfex_row("si", "工业硅", "A", 4, 0),
            _gfex_row("si", "工业硅小计", "", None, None),
        ],
    )
    rows, issues = srr.parse_gfex_payload(day, null_subtotal)
    assert rows == []
    assert any(i["code"] == "null_subtotal_qty" for i in issues)
    assert srr.gfex_variety_presence(null_subtotal["data"])["si"] == "null_subtotal"

    duplicate = _gfex_payload(
        "20261225",
        [
            _gfex_row("si", "工业硅小计", "", 4, 0),
            _gfex_row("si", "工业硅小计", "", 4, 0),
        ],
    )
    rows, issues = srr.parse_gfex_payload(day, duplicate)
    assert rows == []
    assert any(i["code"] == "duplicate_subtotal" for i in issues)

    detail_without_subtotal = _gfex_payload(
        "20261225",
        [_gfex_row("ps", "多晶硅", "A", 0, 0)],
    )
    rows, issues = srr.parse_gfex_payload(day, detail_without_subtotal)
    assert rows == []
    assert any(i["code"] == "missing_subtotal_with_details" for i in issues)


def test_real_gfex_samples_validate_subtotals():
    legacy_file = srr.LEGACY_GFEX_CACHE / "20231229.json"
    if legacy_file.exists():
        payload = json.loads(legacy_file.read_text(encoding="utf-8"))
        rows, issues = srr.parse_gfex_payload(pd.Timestamp("2023-12-29"), payload)
        by_sym = {row["symbol"]: row for row in rows}
        assert by_sym["lc"]["warehouse_receipt"] == 7530.0
        assert by_sym["si"]["warehouse_receipt"] == 38065.0
        assert not [i for i in issues if i["severity"] == "error"]

    first_file = srr.LEGACY_GFEX_CACHE / "20221222.json"
    if first_file.exists():
        payload = json.loads(first_file.read_text(encoding="utf-8"))
        rows, issues = srr.parse_gfex_payload(pd.Timestamp("2022-12-22"), payload)
        assert rows == []
        presence = srr.gfex_variety_presence(payload["data"])
        assert presence["si"] == "no_variety_rows"
        assert presence["ps"] == "no_variety_rows"


def _shfe_record(varname: str, whabbr: str, status: str, qty: float, chg: float) -> dict:
    return {
        "VARID": "",
        "VARNAME": varname,
        "WHABBRNAME": whabbr,
        "ROWSTATUS": status,
        "WRTWGHTS": qty,
        "WRTCHANGE": chg,
    }


def test_parse_shfe_legacy_chinese_names_and_subtotal_only(tmp_path: Path):
    specs = load_universe()
    # Traditional 总计 row with blank VARID (legacy JSON before 2023-11-17).
    path = tmp_path / "20231116.json"
    payload = {
        "o_cursor": [
            _shfe_record("铅$$LEAD", "A$$A", "0", 100, 1),
            _shfe_record("铅$$LEAD", "B$$B", "0", 200, 2),
            _shfe_record("铅$$LEAD", "合计$$Subtotal", "1", 300, 3),
            _shfe_record("铅$$LEAD", "总计$$Total", "2", 300, 3),
            _shfe_record("锡$$TIN", "A$$A", "0", 50, 0),
            _shfe_record("锡$$TIN", "总计$$Total", "2", 50, 0),
        ]
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    rows, issues, presence = srr.parse_shfe_ine_file(
        path, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
    )
    assert not [i for i in issues if i["severity"] == "error"]
    by_sym = {row["symbol"]: row for row in rows}
    assert by_sym["pb"]["warehouse_receipt"] == 300.0
    assert by_sym["pb"]["receipt_chg"] == 3.0
    assert by_sym["pb"]["_audit"]["total_basis"] == "grand_total_row"
    assert by_sym["sn"]["warehouse_receipt"] == 50.0
    assert presence["pb"] == "present_valid"

    # Old stainless-steel report: one official 合计 row and no 总计 row.
    sub_path = tmp_path / "20200102.json"
    sub_payload = {
        "o_cursor": [
            _shfe_record("不锈钢仓库$$Stainless Steel Warehouse", "A$$A", "0", 10, 1),
            _shfe_record("不锈钢仓库$$Stainless Steel Warehouse", "B$$B", "0", 20, 0),
            _shfe_record("不锈钢仓库$$Stainless Steel Warehouse", "合计$$Subtotal", "1", 30, 1),
        ]
    }
    sub_path.write_text(json.dumps(sub_payload), encoding="utf-8")
    rows, issues, _ = srr.parse_shfe_ine_file(
        sub_path, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
    )
    assert not [i for i in issues if i["severity"] == "error"]
    assert len(rows) == 1
    assert rows[0]["symbol"] == "ss"
    assert rows[0]["warehouse_receipt"] == 30.0
    assert rows[0]["_audit"]["total_basis"] == "official_subtotal_only"

    # Official zero in a subtotal-only report must be kept as zero.
    zero_path = tmp_path / "20200103.json"
    zero_payload = {
        "o_cursor": [
            _shfe_record("不锈钢仓库", "A$$A", "0", 0, 0),
            _shfe_record("不锈钢仓库", "合计$$Subtotal", "1", 0, 0),
        ]
    }
    zero_path.write_text(json.dumps(zero_payload), encoding="utf-8")
    rows, _, _ = srr.parse_shfe_ine_file(
        zero_path, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
    )
    assert len(rows) == 1
    assert rows[0]["warehouse_receipt"] == 0.0


def test_real_shfe_legacy_samples_fill_pb_sn_ss_ag():
    specs = load_universe()
    cache = srr.LEGACY_CACHE / "shfe_receipts"
    sample = cache / "20231116.json"
    if not sample.exists():
        pytest.skip("legacy SHFE cache not present")
    rows, issues, _ = srr.parse_shfe_ine_file(
        sample, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
    )
    by_sym = {row["symbol"]: row for row in rows}
    assert not [i for i in issues if i["severity"] == "error"]
    assert by_sym["pb"]["warehouse_receipt"] == 69944.0
    assert by_sym["sn"]["warehouse_receipt"] == 5553.0
    assert by_sym["ss"]["warehouse_receipt"] == 62687.0
    assert by_sym["ss"]["_audit"]["total_basis"] == "grand_total_row"

    zero_sample = cache / "20191210.json"
    if zero_sample.exists():
        rows, _, _ = srr.parse_shfe_ine_file(
            zero_sample, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
        )
        by_sym = {row["symbol"]: row for row in rows}
        assert by_sym["ss"]["warehouse_receipt"] == 0.0
        assert by_sym["ss"]["_audit"]["total_basis"] == "official_subtotal_only"

    ag_sample = cache / "20200521.json"
    if ag_sample.exists():
        rows, _, _ = srr.parse_shfe_ine_file(
            ag_sample, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
        )
        by_sym = {row["symbol"]: row for row in rows}
        assert by_sym["ag"]["warehouse_receipt"] == 2010363.0
        assert by_sym["ag"]["_audit"]["total_basis"] == "official_subtotal_only"
        assert by_sym["ag"]["_audit"]["scope"] == "baseline_gap_fill"


def test_real_ine_legacy_sample_nr():
    specs = load_universe()
    sample = srr.LEGACY_CACHE / "ine_receipts" / "20200812.json"
    if not sample.exists():
        pytest.skip("legacy INE cache not present")
    rows, issues, _ = srr.parse_shfe_ine_file(
        sample, "INE", srr.INE_LEGACY_TARGETS, specs
    )
    assert not [i for i in issues if i["severity"] == "error"]
    assert len(rows) == 1
    assert rows[0]["symbol"] == "nr"
    assert rows[0]["warehouse_receipt"] == 36017.0
    assert rows[0]["source"] == "ine_official_dailystock"


def test_real_czce_cj_legacy_and_ap_forecast_only(tmp_path: Path):
    specs = load_universe()
    sample = srr.LEGACY_CACHE / "czce_receipts" / "20191111.txt"
    if sample.exists():
        cache = tmp_path / "czce"
        cache.mkdir()
        shutil.copyfile(sample, cache / sample.name)
        result = srr.collect_legacy_czce(
            cache,
            specs,
            {"CJ", "SH", "PX", "PR", "PL"},
            through=pd.Timestamp("2023-12-31"),
        )
        assert len(result["rows"]) == 1
        row = result["rows"][0]
        assert row["symbol"] == "CJ"
        assert row["trade_date"] == pd.Timestamp("2019-11-11")
        assert row["warehouse_receipt"] >= 0
        assert row["source"] == "czce_official_whsheet"

    latest = srr.ROLLING_CZCE_CACHE / "20261225.txt"
    if latest.exists():
        blocks = srr._czce_file_blocks(str(latest))
        assert blocks["AP"]["has_receipt_columns"] is False
        assert blocks["AP"]["has_forecast_columns"] is True
        assert blocks["CJ"]["has_receipt_columns"] is True
        assert blocks["SH"]["has_receipt_columns"] is True


def test_collect_gfex_resume_parse_only(tmp_path: Path):
    day = pd.Timestamp("2026-12-25")
    payload = _gfex_payload(
        "20261225",
        [
            _gfex_row("si", "工业硅", "A", 4, -1),
            _gfex_row("si", "工业硅小计", "", 4, -1),
        ],
    )
    cache = tmp_path / "cache"
    meta = tmp_path / "meta"
    cache.mkdir()
    meta.mkdir()
    (cache / "20261225.json").write_text(
        json.dumps(payload, ensure_ascii=False), encoding="utf-8"
    )
    result = srr.collect_gfex(
        [day],
        cache_dir=cache,
        meta_dir=meta,
        parse_only=True,
        progress=False,
    )
    assert result["network_requests"] == 0
    assert len(result["rows"]) == 1
    assert result["rows"][0]["symbol"] == "si"
    assert result["manifest"][0]["cache_hit"] is True
    assert result["manifest"][0]["fetch_status"] == "hit"

    # Corrupt/incorrect cached date is rejected in parse-only mode.
    bad_cache = tmp_path / "bad_cache"
    bad_meta = tmp_path / "bad_meta"
    bad_cache.mkdir()
    bad_meta.mkdir()
    bad_payload = _gfex_payload("20261224", [])
    (bad_cache / "20261225.json").write_text(
        json.dumps(bad_payload, ensure_ascii=False), encoding="utf-8"
    )
    result = srr.collect_gfex(
        [day],
        cache_dir=bad_cache,
        meta_dir=bad_meta,
        parse_only=True,
        progress=False,
    )
    assert result["rows"] == []
    assert any(i["code"] == "invalid_cached_payload" for i in result["issues"])


def test_merge_rows_excludes_existing_and_duplicates():
    specs = load_universe()
    day = pd.Timestamp("2026-12-25")
    existing = {(day, "AP")}
    rows = [
        {
            "trade_date": day,
            "symbol": "si",
            "raw_symbol": "si",
            "warehouse_receipt": 4.0,
            "receipt_chg": 0.0,
            "available_at": day + pd.Timedelta(hours=18),
            "source": "gfex_official_wbill",
            "_audit": {
                "scope": "gfex_2024_plus",
                "exchange": "GFEX",
                "raw_cache": "x.json",
                "raw_locator": "data",
                "total_basis": "subtotal",
                "validation_note": "ok",
            },
        },
        {
            "trade_date": day,
            "symbol": "si",
            "raw_symbol": "si",
            "warehouse_receipt": 4.0,
            "receipt_chg": 0.0,
            "available_at": day + pd.Timedelta(hours=18),
            "source": "gfex_official_wbill",
            "_audit": {
                "scope": "gfex_2024_plus",
                "exchange": "GFEX",
                "raw_cache": "x.json",
                "raw_locator": "data",
                "total_basis": "subtotal",
                "validation_note": "ok",
            },
        },
        {
            "trade_date": day,
            "symbol": "AP",
            "raw_symbol": "AP",
            "warehouse_receipt": 1.0,
            "receipt_chg": 0.0,
            "available_at": day + pd.Timedelta(hours=18),
            "source": "czce_official_whsheet",
            "_audit": {"scope": "addition_pre2024", "exchange": "CZCE"},
        },
    ]
    clean, audit, skipped = srr.merge_rows(rows, existing)
    assert len(clean) == 1
    assert clean[0]["symbol"] == "si"
    assert len(audit) == 1
    assert audit[0]["unit"] == "原始发布量"
    assert "raw exchange-published" in audit[0]["unit_note"]
    assert len(skipped) == 2
    df = enforce_schema(pd.DataFrame(clean), WAREHOUSE_RECEIPTS_SCHEMA)
    srr.validate_output_df(df, specs, existing, day)


def test_published_overlap_validation_allows_pre_and_post_publication(tmp_path: Path):
    specs = load_universe()
    day = pd.Timestamp("2026-12-25")
    candidate = enforce_schema(
        pd.DataFrame(
            [
                {
                    "trade_date": day,
                    "symbol": "si",
                    "raw_symbol": "si",
                    "warehouse_receipt": 4.0,
                    "receipt_chg": -1.0,
                    "available_at": day + pd.Timedelta(hours=18),
                    "source": "gfex_official_wbill",
                }
            ]
        ),
        WAREHOUSE_RECEIPTS_SCHEMA,
    )
    candidate_path = tmp_path / "candidate.parquet"
    candidate.to_parquet(candidate_path, index=False)
    candidate_disk = pd.read_parquet(candidate_path)

    # Pre-publication: strict validation against an empty/Phase2 key set passes.
    srr.validate_output_df(candidate_disk, specs, set(), day)
    with pytest.raises(ValueError, match="Overlap with existing canonical rows"):
        srr.validate_output_df(candidate_disk, specs, {(day, "si")}, day)

    # Post-publication: matching key is accepted; receipt_chg is recomputed by
    # canonical rolling across the longer history and intentionally not compared.
    canonical = candidate.copy()
    canonical["receipt_chg"] = 123.0
    canonical_path = tmp_path / "canonical.parquet"
    canonical.to_parquet(canonical_path, index=False)
    canonical_disk = pd.read_parquet(canonical_path)
    assert srr.validate_published_receipt_overlaps(candidate_disk, canonical_disk) == 1

    # Pre-publication overlap is empty and therefore has no conflicts.
    unrelated = canonical.copy()
    unrelated["symbol"] = "lc"
    unrelated_path = tmp_path / "unrelated.parquet"
    unrelated.to_parquet(unrelated_path, index=False)
    assert (
        srr.validate_published_receipt_overlaps(candidate_disk, pd.read_parquet(unrelated_path))
        == 0
    )

    # Unexplained conflicting overlaps are rejected for quantity, availability and source.
    for column, value in (
        ("warehouse_receipt", 5.0),
        ("available_at", day + pd.Timedelta(hours=19)),
        ("source", "shfe_official_dailystock"),
    ):
        conflict = canonical.copy()
        conflict.loc[0, column] = value
        conflict_path = tmp_path / f"conflict_{column}.parquet"
        conflict.to_parquet(conflict_path, index=False)
        with pytest.raises(ValueError, match=column):
            srr.validate_published_receipt_overlaps(
                candidate_disk, pd.read_parquet(conflict_path)
            )


def test_output_parquet_and_audit_contract():
    output = srr.OUTPUT_PARQUET
    if not output.exists():
        pytest.skip("receipts_extra output not generated yet")
    specs = load_universe()
    df = pd.read_parquet(output)
    assert list(df.columns) == list(WAREHOUSE_RECEIPTS_SCHEMA)
    assert len(df) > 0
    through = srr._latest_through()
    phase2_keys = srr.load_existing_receipt_keys([srr.PHASE2_RECEIPTS])
    # Retain strict no-overlap validation against the frozen Phase 2 table.
    srr.validate_output_df(df, specs, phase2_keys, through)
    candidate_keys = {
        (pd.Timestamp(day).normalize(), str(symbol))
        for day, symbol in zip(df["trade_date"], df["symbol"])
    }
    assert candidate_keys.isdisjoint(phase2_keys)

    # Candidate rows already published into canonical rolling must overlap with
    # identical quantities, availability and source; otherwise reject the conflict.
    canonical = pd.read_parquet(srr.ROLLING_RECEIPTS)
    canonical_keys = {
        (pd.Timestamp(day).normalize(), str(symbol))
        for day, symbol in zip(canonical["trade_date"], canonical["symbol"])
    }
    matched_keys = candidate_keys & canonical_keys
    assert srr.validate_published_receipt_overlaps(df, canonical) == len(matched_keys)

    symbols = set(df["symbol"])
    for sym in ("si", "lc", "ps", "CJ", "nr", "pb", "sn", "ss"):
        assert sym in symbols
    assert not any(specs[s].exchange == "DCE" for s in symbols)
    assert set(df["source"]) <= {
        "gfex_official_wbill",
        "shfe_official_dailystock",
        "ine_official_dailystock",
        "czce_official_whsheet",
    }
    assert df[(df["symbol"] == "AP") & (df["trade_date"] > pd.Timestamp("2026-05-29"))].empty
    # GFEX 2024+ si/lc rows are additional, not duplicates of existing pre-2024 rows.
    rolling = pd.read_parquet(
        srr.ROLLING_CALENDAR_FILE, columns=["trade_date"]
    )["trade_date"]
    rolling_dates = set(pd.to_datetime(rolling).dt.normalize())
    for sym in ("si", "lc"):
        sub = df[df["symbol"] == sym]
        assert set(sub["trade_date"]) == rolling_dates
        assert sub["trade_date"].max() == srr._latest_through()
    assert df[df["symbol"] == "ps"]["trade_date"].max() == srr._latest_through()

    extra = srr.EXTRA_DIR
    for name in (
        "audit_summary.json",
        "audit_rows.csv",
        "issues.csv",
        "absent_disclosures.csv",
        "sources_and_units.csv",
        "gfex_fetch_manifest.csv",
    ):
        assert (extra / name).exists(), name
    absent = pd.read_csv(extra / "absent_disclosures.csv")
    ap_gap = absent[
        (absent["symbol"] == "AP")
        & (absent["start_date"] == "2026-06-01")
        & (absent["end_date"] == "2026-12-25")
    ]
    assert len(ap_gap) == 1
    assert ap_gap.iloc[0]["classification"] == "absent_disclosure_forecast_only"
    for sym, start, end in (
        ("si", "2022-12-22", "2023-06-19"),
        ("lc", "2023-07-21", "2023-12-05"),
        ("ps", "2024-12-26", "2025-04-02"),
    ):
        match = absent[
            (absent["symbol"] == sym)
            & (absent["start_date"] == start)
            & (absent["end_date"] == end)
        ]
        assert len(match) == 1, (sym, start, end)
        assert str(match.iloc[0]["classification"]).startswith("absent_disclosure_")
    summary = json.loads((extra / "audit_summary.json").read_text(encoding="utf-8"))
    assert summary["through"] == "2026-12-25"
    assert summary["row_counts"]["total_added"] == len(df)
    assert summary["row_counts"]["by_scope"]["addition_pre2024"] == 7309
    assert summary["row_counts"]["by_scope"]["gfex_2024_plus"] == 1868


def test_unit_metadata_silver_kg_and_gfex_raw_quantity():
    assert srr._unit_for("SHFE", "ag")[0] == "千克"
    ag_note = srr._unit_for("SHFE", "ag")[1]
    assert "kilograms" in ag_note and "NOT tonnes" in ag_note
    for sym in ("pb", "sn", "ss"):
        assert srr._unit_for("SHFE", sym)[0] == "吨"
    assert srr._unit_for("INE", "nr")[0] == "吨"

    gfex_unit, gfex_note = srr._unit_for("GFEX", "si")
    assert gfex_unit == "原始发布量"
    assert "raw exchange-published" in gfex_note
    assert "no unit" in gfex_note.lower()

    rows = srr.sources_and_units_rows()
    shfe_rows = [row for row in rows if row["exchange"] == "SHFE"]
    assert len(shfe_rows) == 2
    ag_row = next(row for row in shfe_rows if row["symbols"].startswith("ag"))
    other_shfe_row = next(row for row in shfe_rows if row["symbols"].startswith("pb"))
    assert ag_row["unit"] == "千克"
    assert other_shfe_row["unit"] == "吨"
    assert "白银 单位：千克" in ag_row["unit_evidence"]
    assert "data/raw/rolling/cache/stock/20261225.html" in ag_row["unit_evidence"]
    assert "2010363" in ag_row["unit_evidence"]
    assert "2007088" in ag_row["unit_evidence"]
    assert "pb;sn;ss" in other_shfe_row["symbols"]
    assert "千克" not in other_shfe_row["unit"]

    gfex_row = next(row for row in rows if row["exchange"] == "GFEX")
    assert gfex_row["unit"] == "原始发布量"
    assert "raw exchange-published quantity" in gfex_row["unit_evidence"]
    assert "data/raw/rolling/cache/gfex_receipts/YYYYMMDD.json" in gfex_row["cache_evidence"]
    assert "data/raw/rolling/receipts_extra/cache/gfex_receipts/YYYYMMDD.json" in gfex_row[
        "cache_evidence"
    ]


def test_ag_kg_unit_raw_values_unchanged_and_continuous():
    specs = load_universe()
    cache = srr.LEGACY_CACHE / "shfe_receipts"
    first = cache / "20200521.json"
    second = cache / "20200522.json"
    if not first.exists() or not second.exists():
        pytest.skip("legacy SHFE cache samples not present")
    rows1, issues1, _ = srr.parse_shfe_ine_file(
        first, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
    )
    rows2, issues2, _ = srr.parse_shfe_ine_file(
        second, "SHFE", srr.SHFE_LEGACY_TARGETS, specs
    )
    assert not [issue for issue in issues1 + issues2 if issue["severity"] == "error"]
    by_sym1 = {row["symbol"]: row for row in rows1}
    by_sym2 = {row["symbol"]: row for row in rows2}
    assert by_sym1["ag"]["warehouse_receipt"] == 2010363.0
    assert by_sym1["ag"]["receipt_chg"] == 3981.0
    assert by_sym2["ag"]["warehouse_receipt"] == 2007088.0
    assert by_sym2["ag"]["receipt_chg"] == -3275.0
    assert by_sym1["ag"]["warehouse_receipt"] - 3275.0 == by_sym2["ag"]["warehouse_receipt"]

    row = dict(by_sym1["ag"])
    row["_audit"] = dict(row["_audit"])
    clean, audit_rows, skipped = srr.merge_rows([row], set())
    assert skipped == []
    assert len(clean) == 1
    assert clean[0]["warehouse_receipt"] == 2010363.0
    assert audit_rows[0]["unit"] == "千克"
    assert "kilograms" in audit_rows[0]["unit_note"]


def test_collect_gfex_parse_only_uses_chrome_fallback_cache(tmp_path: Path):
    day = pd.Timestamp("2026-12-25")
    payload = _gfex_payload(
        "20261225",
        [
            _gfex_row("si", "工业硅", "A", 4, -1),
            _gfex_row("si", "工业硅小计", "", 4, -1),
        ],
    )
    primary = tmp_path / "receipts_extra" / "cache" / "gfex_receipts"
    meta = tmp_path / "receipts_extra" / "cache" / "gfex_receipts_meta"
    chrome_cache = tmp_path / "rolling" / "cache" / "gfex_receipts"
    primary.mkdir(parents=True)
    meta.mkdir(parents=True)
    chrome_cache.mkdir(parents=True)
    fallback_file = chrome_cache / "20261225.json"
    fallback_file.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

    result = srr.collect_gfex(
        [day],
        cache_dir=primary,
        meta_dir=meta,
        fallback_cache_dir=chrome_cache,
        parse_only=True,
        progress=False,
    )
    expected_path = srr._rel(fallback_file)
    assert result["network_requests"] == 0
    assert len(result["rows"]) == 1
    assert result["rows"][0]["warehouse_receipt"] == 4.0
    assert result["rows"][0]["_audit"]["raw_cache"] == expected_path
    assert result["manifest"][0]["cache_hit"] is True
    assert result["manifest"][0]["fetch_status"] == "hit"
    assert result["manifest"][0]["cache_path"] == expected_path
    assert result["manifest"][0]["sha256"] == srr._sha256(fallback_file.read_bytes())
    assert result["cache_paths"][day] == expected_path
    # Fallback is read-only; nothing is copied into the dedicated cache dir.
    assert not (primary / "20261225.json").exists()
    meta_file = meta / "20261225.json"
    assert meta_file.exists()
    meta_obj = json.loads(meta_file.read_text(encoding="utf-8"))
    assert meta_obj["cache_path"] == expected_path
    assert meta_obj["cache_hit_inferred"] is True

    # When the dedicated cache exists, it takes precedence over the fallback.
    dedicated_payload = _gfex_payload(
        "20261225",
        [
            _gfex_row("si", "工业硅", "A", 9, 1),
            _gfex_row("si", "工业硅小计", "", 9, 1),
        ],
    )
    (primary / "20261225.json").write_text(
        json.dumps(dedicated_payload, ensure_ascii=False), encoding="utf-8"
    )
    result2 = srr.collect_gfex(
        [day],
        cache_dir=primary,
        meta_dir=meta,
        fallback_cache_dir=chrome_cache,
        parse_only=True,
        progress=False,
    )
    assert result2["rows"][0]["warehouse_receipt"] == 9.0
    assert (
        result2["rows"][0]["_audit"]["raw_cache"]
        == srr._rel(primary / "20261225.json")
    )
    assert result2["manifest"][0]["cache_path"] == srr._rel(primary / "20261225.json")


def test_candidate_published_noop_detection(tmp_path: Path):
    day = pd.Timestamp("2026-12-25")
    df = pd.DataFrame(
        [
            {
                "trade_date": day,
                "symbol": "si",
                "raw_symbol": "si",
                "warehouse_receipt": 4.0,
                "receipt_chg": -1.0,
                "available_at": day + pd.Timedelta(hours=18),
                "source": "gfex_official_wbill",
            }
        ]
    )
    df = enforce_schema(df, WAREHOUSE_RECEIPTS_SCHEMA)
    candidate = tmp_path / "warehouse_receipts.parquet"
    df.to_parquet(candidate, index=False)
    assert srr.candidate_is_fully_published(candidate, {(day, "si")}) is True
    assert srr.candidate_is_fully_published(candidate, {(day, "lc")}) is False
    assert srr.candidate_is_fully_published(tmp_path / "missing.parquet", {(day, "si")}) is False

    # Contract checks for the regenerated reports, when present.
    extra = srr.EXTRA_DIR
    audit_path = extra / "audit_rows.csv"
    if not audit_path.exists():
        return
    audit = pd.read_csv(audit_path, dtype={"symbol": str})
    ag_audit = audit[audit["symbol"] == "ag"]
    assert not ag_audit.empty
    assert set(ag_audit["unit"]) == {"千克"}
    assert ag_audit["unit_note"].str.contains("kilograms").all()
    shfe_other = audit[
        (audit["exchange"] == "SHFE") & audit["symbol"].isin(["pb", "sn", "ss"])
    ]
    assert set(shfe_other["unit"]) == {"吨"}
    gfex_audit = audit[audit["exchange"] == "GFEX"]
    assert set(gfex_audit["unit"]) == {"原始发布量"}

    units = pd.read_csv(extra / "sources_and_units.csv")
    ag_units = units[
        (units["exchange"] == "SHFE") & units["symbols"].str.startswith("ag")
    ]
    assert len(ag_units) == 1
    assert ag_units.iloc[0]["unit"] == "千克"
    assert "白银 单位：千克" in ag_units.iloc[0]["unit_evidence"]
    pb_units = units[
        (units["exchange"] == "SHFE") & units["symbols"].str.startswith("pb")
    ]
    assert len(pb_units) == 1
    assert pb_units.iloc[0]["unit"] == "吨"
    gfex_units = units[units["exchange"] == "GFEX"]
    assert len(gfex_units) == 1
    assert gfex_units.iloc[0]["unit"] == "原始发布量"

    manifest = pd.read_csv(extra / "gfex_fetch_manifest.csv")
    assert len(manifest) == 723
    assert manifest["cache_path"].notna().all()
    assert manifest["cache_path"].str.startswith(
        "data/raw/rolling/receipts_extra/cache/gfex_receipts/"
    ).all()


def test_run_preserves_candidate_outputs_when_already_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    day = pd.Timestamp("2026-12-25")
    df = enforce_schema(
        pd.DataFrame(
            [
                {
                    "trade_date": day,
                    "symbol": "si",
                    "raw_symbol": "si",
                    "warehouse_receipt": 4.0,
                    "receipt_chg": -1.0,
                    "available_at": day + pd.Timedelta(hours=18),
                    "source": "gfex_official_wbill",
                }
            ]
        ),
        WAREHOUSE_RECEIPTS_SCHEMA,
    )
    extra = tmp_path / "receipts_extra"
    extra.mkdir()
    candidate = extra / "warehouse_receipts.parquet"
    df.to_parquet(candidate, index=False)
    summary_text = json.dumps({"row_counts": {"total_added": 1}})
    (extra / "audit_summary.json").write_text(summary_text, encoding="utf-8")
    (extra / "audit_rows.csv").write_text(
        "trade_date,symbol,exchange,source,warehouse_receipt,receipt_chg,"
        "available_at,unit,unit_note,scope,raw_cache,raw_locator,total_basis,"
        "validation_note\n",
        encoding="utf-8",
    )
    (extra / "issues.csv").write_text(
        "trade_date,exchange,symbol,stage,code,detail,severity,evidence\n",
        encoding="utf-8",
    )
    (extra / "absent_disclosures.csv").write_text(
        "symbol,exchange,start_date,end_date,trading_days,classification,evidence,detail\n",
        encoding="utf-8",
    )
    (extra / "gfex_fetch_manifest.csv").write_text("trade_date\n", encoding="utf-8")
    canonical = tmp_path / "canonical.parquet"
    enforce_schema(
        pd.DataFrame(
            [
                {
                    "trade_date": day,
                    "symbol": "si",
                    "raw_symbol": "si",
                    "warehouse_receipt": 4.0,
                    "receipt_chg": 123.0,
                    "available_at": day + pd.Timedelta(hours=18),
                    "source": "gfex_official_wbill",
                }
            ]
        ),
        WAREHOUSE_RECEIPTS_SCHEMA,
    ).to_parquet(canonical, index=False)
    before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in extra.iterdir()}
    monkeypatch.setattr(srr, "OUTPUT_PARQUET", candidate)
    monkeypatch.setattr(srr, "EXTRA_DIR", extra)
    monkeypatch.setattr(srr, "ROLLING_RECEIPTS", canonical)
    monkeypatch.setattr(srr, "PHASE2_RECEIPTS", tmp_path / "missing_phase2.parquet")
    monkeypatch.setattr(srr, "_latest_through", lambda: day)
    monkeypatch.setattr(srr, "_load_calendars", lambda: ([day], [day]))
    monkeypatch.setattr(
        srr,
        "collect_gfex",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("collect_gfex must not run when candidate is published")
        ),
    )
    result = srr.run(parse_only=True, include_legacy=False, progress=False)
    assert result["published_noop"] is True
    assert len(result["df"]) == 1
    assert result["summary"]["row_counts"]["total_added"] == 1
    after = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in extra.iterdir()}
    assert before == after


def test_run_noop_rejects_inconsistent_canonical_quantities(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    day = pd.Timestamp("2026-12-25")
    candidate_df = enforce_schema(
        pd.DataFrame(
            [
                {
                    "trade_date": day,
                    "symbol": "si",
                    "raw_symbol": "si",
                    "warehouse_receipt": 4.0,
                    "receipt_chg": -1.0,
                    "available_at": day + pd.Timedelta(hours=18),
                    "source": "gfex_official_wbill",
                }
            ]
        ),
        WAREHOUSE_RECEIPTS_SCHEMA,
    )
    canonical_df = candidate_df.copy()
    canonical_df["warehouse_receipt"] = 5.0
    canonical_df["receipt_chg"] = 1.0
    extra = tmp_path / "receipts_extra"
    extra.mkdir()
    candidate = extra / "warehouse_receipts.parquet"
    candidate_df.to_parquet(candidate, index=False)
    canonical = tmp_path / "canonical.parquet"
    canonical_df.to_parquet(canonical, index=False)
    before = {p.name: p.read_bytes() for p in extra.iterdir()}
    monkeypatch.setattr(srr, "OUTPUT_PARQUET", candidate)
    monkeypatch.setattr(srr, "EXTRA_DIR", extra)
    monkeypatch.setattr(srr, "ROLLING_RECEIPTS", canonical)
    monkeypatch.setattr(srr, "PHASE2_RECEIPTS", tmp_path / "missing_phase2.parquet")
    monkeypatch.setattr(srr, "_latest_through", lambda: day)
    monkeypatch.setattr(srr, "_load_calendars", lambda: ([day], [day]))
    monkeypatch.setattr(
        srr,
        "collect_gfex",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("collect_gfex must not run for a published candidate")
        ),
    )
    with pytest.raises(ValueError, match="Conflicting overlap with canonical rolling receipts"):
        srr.run(parse_only=True, include_legacy=False, progress=False)
    assert {p.name: p.read_bytes() for p in extra.iterdir()} == before
