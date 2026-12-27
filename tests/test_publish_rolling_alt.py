"""Offline tests for rolling alternative-data publication, coverage and project basis."""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from alphaforge.data.macro_context import load_phase3_context
from alphaforge.data.schemas import SPOT_BASIS_SCHEMA, WAREHOUSE_RECEIPTS_SCHEMA
from alphaforge.evaluator.demo import example_frames

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import publish_rolling_alt as publication  # noqa: E402


DATES = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"])
SYMBOLS = ("rb", "m", "CF")
DOMINANT = {"rb": "SHFE.rb2405", "m": "DCE.m2405", "CF": "CZCE.CF405"}
CLOSES = {
    "rb": [3470.0, 3490.0, 3505.0, 3520.0],
    "m": [2790.0, 2810.0, 2820.0, 2830.0],
    "CF": [14990.0, 15010.0, 15030.0, 15050.0],
}
EIGHTEEN = pd.Timedelta(hours=18)


def _basis_row(
    day: pd.Timestamp,
    symbol: str,
    *,
    spot_price: float,
    near_contract: str | None,
    near_price: float | None,
    dom_contract: str | None,
    dom_price: float | None,
    source: str,
    raw_symbol: str,
    available_at: pd.Timestamp | None = None,
) -> dict:
    def leg(contract, price):
        if contract is None or price is None:
            return contract, price, math.nan, math.nan
        return contract, price, price - spot_price, price / spot_price - 1.0

    near_contract, near_price, near_basis, near_basis_rate = leg(near_contract, near_price)
    dom_contract, dom_price, dom_basis, dom_basis_rate = leg(dom_contract, dom_price)
    return {
        "trade_date": pd.Timestamp(day),
        "symbol": symbol,
        "raw_symbol": raw_symbol,
        "spot_price": spot_price,
        "near_contract": near_contract,
        "near_price": near_price,
        "dom_contract": dom_contract,
        "dom_price": dom_price,
        "near_basis": near_basis,
        "dom_basis": dom_basis,
        "near_basis_rate": near_basis_rate,
        "dom_basis_rate": dom_basis_rate,
        "available_at": available_at if available_at is not None else day + EIGHTEEN,
        "source": source,
    }


def _basis_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows, columns=list(SPOT_BASIS_SCHEMA))
    for column in ("trade_date", "available_at"):
        frame[column] = pd.to_datetime(frame[column]).astype("datetime64[ns]")
    for column in ("symbol", "raw_symbol", "near_contract", "dom_contract", "source"):
        frame[column] = frame[column].astype("string")
    for column in (
        "spot_price",
        "near_price",
        "dom_price",
        "near_basis",
        "dom_basis",
        "near_basis_rate",
        "dom_basis_rate",
    ):
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    return frame


def _receipt_row(
    day: pd.Timestamp,
    symbol: str,
    receipt: float,
    *,
    source: str,
    receipt_chg: float = 999.0,
    raw_symbol: str | None = None,
) -> dict:
    return {
        "trade_date": pd.Timestamp(day),
        "symbol": symbol,
        "raw_symbol": raw_symbol or symbol,
        "warehouse_receipt": float(receipt),
        "receipt_chg": float(receipt_chg),
        "available_at": day + EIGHTEEN,
        "source": source,
    }


def _receipt_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows, columns=list(WAREHOUSE_RECEIPTS_SCHEMA))
    for column in ("trade_date", "available_at"):
        frame[column] = pd.to_datetime(frame[column]).astype("datetime64[ns]")
    for column in ("symbol", "raw_symbol", "source"):
        frame[column] = frame[column].astype("string")
    for column in ("warehouse_receipt", "receipt_chg"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    return frame


def _truth_frame() -> pd.DataFrame:
    rows = []
    for pos, day in enumerate(DATES):
        for symbol in SYMBOLS:
            rows.append(
                {
                    "trade_date": day,
                    "symbol": symbol,
                    "dominant_contract": DOMINANT[symbol],
                    "close_raw": CLOSES[symbol][pos],
                    "return_status": "ok",
                }
            )
    frame = pd.DataFrame(rows)
    frame["trade_date"] = frame["trade_date"].astype("datetime64[ns]")
    frame["symbol"] = frame["symbol"].astype("string")
    frame["dominant_contract"] = frame["dominant_contract"].astype("string")
    frame["return_status"] = frame["return_status"].astype("string")
    return frame


def _write_parquet(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False)


def _build_publication_env(tmp_path: Path) -> dict:
    root = tmp_path / "processed" / "rolling"
    raw_root = tmp_path / "raw" / "rolling"
    reports = tmp_path / "reports"
    root.mkdir(parents=True)
    _write_parquet(_truth_frame(), root / "real_returns.parquet")

    existing_spot = _basis_frame(
        [
            _basis_row(
                DATES[0],
                "rb",
                spot_price=3490.0,
                near_contract="rb2403",
                near_price=3400.0,
                dom_contract="rb2405",
                dom_price=3470.0,
                source="legacy_spot",
                raw_symbol="旧螺纹",
            ),
            _basis_row(
                DATES[0],
                "m",
                spot_price=2800.0,
                near_contract="m2403",
                near_price=2780.0,
                dom_contract="m2405",
                dom_price=2790.0,
                source="legacy_spot",
                raw_symbol="旧豆粕",
            ),
        ]
    )
    _write_parquet(existing_spot, root / "alt" / "spot_basis.parquet")
    existing_receipts = _receipt_frame(
        [
            _receipt_row(DATES[0], "rb", 100, source="legacy_receipt", raw_symbol="旧仓单"),
            _receipt_row(DATES[1], "rb", 120, source="legacy_receipt", raw_symbol="旧仓单"),
        ]
    )
    _write_parquet(existing_receipts, root / "alt" / "warehouse_receipts.parquet")

    spot_candidate = _basis_frame(
        [
            _basis_row(
                DATES[0],
                "rb",
                spot_price=3490.0,
                near_contract="rb2403",
                near_price=3400.0,
                dom_contract="SHFE.rb2405",
                dom_price=3470.0,
                source="100ppi_sf_day",
                raw_symbol="螺纹钢",
            ),
            _basis_row(
                DATES[1],
                "rb",
                spot_price=3510.0,
                near_contract="rb2403",
                near_price=3420.0,
                dom_contract="SHFE.rb2405",
                dom_price=3490.0,
                source="100ppi_sf_day",
                raw_symbol="螺纹钢",
            ),
        ]
    )
    _write_parquet(spot_candidate, raw_root / "basis_built" / "spot_basis.parquet")

    project_candidate = _basis_frame(
        [
            _basis_row(
                DATES[1],
                "rb",
                spot_price=3510.0,
                near_contract=None,
                near_price=None,
                dom_contract="SHFE.rb2405",
                dom_price=3490.0,
                source="100ppi_sf_day+rolling_real_returns_close_raw",
                raw_symbol="螺纹钢",
            ),
            _basis_row(
                DATES[0],
                "m",
                spot_price=2800.0,
                near_contract=None,
                near_price=None,
                dom_contract="DCE.m2405",
                dom_price=2790.0,
                source="100ppi_sf_day+rolling_real_returns_close_raw",
                raw_symbol="豆粕",
            ),
            _basis_row(
                DATES[2],
                "CF",
                spot_price=14950.0,
                near_contract=None,
                near_price=None,
                dom_contract="CZCE.CF405",
                dom_price=15030.0,
                source="100ppi_sf_day+rolling_real_returns_close_raw",
                raw_symbol="棉花",
            ),
        ]
    )
    _write_parquet(project_candidate, raw_root / "basis_built" / "project_basis.parquet")

    dce_candidate = _receipt_frame(
        [
            _receipt_row(DATES[0], "m", 50, source="dce_official_test", raw_symbol="豆粕"),
            _receipt_row(DATES[1], "m", 55, source="dce_official_test", raw_symbol="豆粕"),
            _receipt_row(DATES[2], "m", 52, source="dce_official_test", raw_symbol="豆粕"),
        ]
    )
    _write_parquet(
        dce_candidate,
        raw_root / "dce_official" / "warehouse_receipts.parquet",
    )
    extra_candidate = _receipt_frame(
        [
            _receipt_row(DATES[1], "rb", 120, source="receipts_extra_test", raw_symbol="螺纹钢"),
            _receipt_row(DATES[2], "rb", 130, source="receipts_extra_test", raw_symbol="螺纹钢"),
            _receipt_row(DATES[0], "CF", 200, source="receipts_extra_test", raw_symbol="棉花"),
            # Same key/value as the DCE candidate: accepted without creating a duplicate.
            _receipt_row(DATES[1], "m", 55, source="receipts_extra_test", raw_symbol="豆粕"),
        ]
    )
    _write_parquet(
        extra_candidate,
        raw_root / "receipts_extra" / "warehouse_receipts.parquet",
    )
    return {"root": root, "raw_root": raw_root, "reports": reports}


def test_publish_dry_run_does_not_modify_real_tables_or_write_reports(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    spot_before = spot_path.read_bytes()
    receipts_before = receipts_path.read_bytes()
    logs: list[str] = []

    summary = publication.publish(
        env["root"],
        env["raw_root"],
        env["reports"],
        dry_run=True,
        log=logs.append,
    )

    assert summary["dry_run"] is True
    assert summary["published"] is False
    assert [item["table"] for item in summary["planned"]] == [
        "spot_basis",
        "project_basis",
        "warehouse_receipts",
    ]
    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not (env["reports"] / publication.COVERAGE_JSON_NAME).exists()
    assert not (env["reports"] / publication.GAP_CSV_NAME).exists()
    assert any("DRY RUN valid spot_basis" in line for line in logs)
    assert any("DRY RUN: no rolling or report files written" in line for line in logs)


def test_publish_merges_preserves_existing_receipts_and_writes_coverage(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    logs: list[str] = []

    summary = publication.publish(
        env["root"],
        env["raw_root"],
        env["reports"],
        log=logs.append,
    )

    assert summary["published"] is True
    assert {item["table"] for item in summary["planned"]} == {
        "spot_basis",
        "project_basis",
        "warehouse_receipts",
    }

    spot = pd.read_parquet(env["root"] / "alt" / "spot_basis.parquet")
    spot = spot.set_index(["trade_date", "symbol"])
    assert len(spot) == 3
    assert spot.loc[(DATES[0], "rb"), "source"] == "legacy_spot"
    assert spot.loc[(DATES[0], "rb"), "raw_symbol"] == "旧螺纹"
    assert spot.loc[(DATES[0], "m"), "source"] == "legacy_spot"
    assert spot.loc[(DATES[1], "rb"), "source"] == "100ppi_sf_day"
    assert spot.loc[(DATES[1], "rb"), "dom_basis_rate"] == pytest.approx(3490.0 / 3510.0 - 1.0)

    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet")
    project = project.set_index(["trade_date", "symbol"])
    assert len(project) == 3
    assert project.loc[(DATES[1], "rb"), "dom_contract"] == "SHFE.rb2405"
    assert project.loc[(DATES[2], "CF"), "dom_contract"] == "CZCE.CF405"
    assert project.loc[(DATES[0], "m"), "dom_basis"] == pytest.approx(-10.0)
    assert pd.isna(project.loc[(DATES[1], "rb"), "near_contract"])

    receipts = pd.read_parquet(env["root"] / "alt" / "warehouse_receipts.parquet")
    assert not receipts.duplicated(["trade_date", "symbol"]).any()
    keys = list(zip(receipts["trade_date"], receipts["symbol"]))
    assert keys == sorted(keys)
    by_key = receipts.set_index(["trade_date", "symbol"])
    assert len(receipts) == 7
    assert by_key.loc[(DATES[0], "rb"), "source"] == "legacy_receipt"
    assert by_key.loc[(DATES[1], "rb"), "source"] == "legacy_receipt"
    assert by_key.loc[(DATES[2], "rb"), "source"] == "receipts_extra_test"
    assert by_key.loc[(DATES[1], "m"), "source"] == "dce_official_test"

    rb = receipts.loc[receipts["symbol"].eq("rb")].sort_values("trade_date")
    assert rb["receipt_chg"].tolist()[0] != rb["receipt_chg"].tolist()[0]  # NaN first
    assert rb["receipt_chg"].iloc[1] == pytest.approx(20.0)
    assert rb["receipt_chg"].iloc[2] == pytest.approx(10.0)
    m = receipts.loc[receipts["symbol"].eq("m")].sort_values("trade_date")
    assert np.isnan(m["receipt_chg"].iloc[0])
    assert m["receipt_chg"].iloc[1:].tolist() == pytest.approx([5.0, -3.0])
    cf = receipts.loc[receipts["symbol"].eq("CF")]
    assert np.isnan(cf["receipt_chg"].iloc[0])

    report_path = env["reports"] / publication.COVERAGE_JSON_NAME
    gaps_path = env["reports"] / publication.GAP_CSV_NAME
    assert report_path.is_file() and gaps_path.is_file()
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["target"]["research_symbols"] == 61
    assert report["target"]["valid_return_pairs"] == 12
    assert set(report["series"]) == {"spot_basis", "project_basis", "warehouse_receipts"}
    assert report["series"]["spot_basis"]["valid_pairs_covered"] == 3
    assert report["series"]["spot_basis"]["valid_pairs_missing"] == 9
    assert report["series"]["spot_basis"]["coverage_pct"] == pytest.approx(25.0)
    assert report["series"]["project_basis"]["valid_pairs_covered"] == 3
    assert report["series"]["warehouse_receipts"]["valid_pairs_covered"] == 7
    assert set(report["series"]["spot_basis"]["by_source"]) == {
        "legacy_spot",
        "100ppi_sf_day",
    }
    assert report["series"]["spot_basis"]["by_symbol"]["rb"]["missing_dates"] == [
        "2024-01-04",
        "2024-01-05",
    ]
    spot_segments = [
        segment
        for segment in report["series"]["spot_basis"]["missing_segments"]
        if segment["symbol"] == "rb"
    ]
    assert spot_segments == [
        {
            "symbol": "rb",
            "start_date": "2024-01-04",
            "end_date": "2024-01-05",
            "missing_sessions": 2,
        }
    ]
    gaps = pd.read_csv(gaps_path)
    assert list(gaps.columns) == [
        "series",
        "symbol",
        "start_date",
        "end_date",
        "missing_sessions",
        "expected_sessions",
        "coverage_pct",
        "sources_observed",
    ]
    spot_gap = gaps.loc[
        gaps["series"].eq("spot_basis")
        & gaps["symbol"].eq("rb")
        & gaps["start_date"].eq("2024-01-04")
    ].iloc[0]
    assert spot_gap["end_date"] == "2024-01-05"
    assert spot_gap["missing_sessions"] == 2
    assert spot_gap["expected_sessions"] == 4
    assert set(gaps["series"]) == {"spot_basis", "project_basis", "warehouse_receipts"}


def test_publish_skips_missing_candidates_explicitly(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    for folder in ("basis_built", "dce_official", "receipts_extra"):
        candidate_dir = env["raw_root"] / folder
        for path in candidate_dir.glob("*.parquet"):
            path.unlink()
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    spot_before = spot_path.read_bytes()
    receipts_before = receipts_path.read_bytes()
    logs: list[str] = []

    summary = publication.publish(
        env["root"],
        env["raw_root"],
        env["reports"],
        log=logs.append,
    )

    assert summary["published"] is False
    assert summary["planned"] == []
    assert len(summary["skipped"]) == 4
    assert any("SKIP spot_basis: missing candidate" in line for line in logs)
    assert any("SKIP project_basis: missing candidate" in line for line in logs)
    assert any("SKIP dce_official: missing candidate" in line for line in logs)
    assert any("SKIP receipts_extra: missing candidate" in line for line in logs)
    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    assert not env["reports"].exists()


def test_coverage_requires_usable_values_and_preserves_evidence(tmp_path) -> None:
    root = tmp_path / "processed" / "rolling"
    root.mkdir(parents=True)
    _write_parquet(_truth_frame(), root / "real_returns.parquet")
    _write_parquet(
        _basis_frame(
            [
                _basis_row(
                    DATES[0],
                    "rb",
                    spot_price=3490.0,
                    near_contract="rb2403",
                    near_price=3400.0,
                    dom_contract="SHFE.rb2405",
                    dom_price=3470.0,
                    source="vendor_spot",
                    raw_symbol="螺纹钢",
                ),
                _basis_row(
                    DATES[1],
                    "rb",
                    spot_price=3510.0,
                    near_contract="rb2403",
                    near_price=3420.0,
                    dom_contract=None,
                    dom_price=None,
                    source="vendor_spot",
                    raw_symbol="螺纹钢",
                ),
                _basis_row(
                    DATES[0],
                    "m",
                    spot_price=2800.0,
                    near_contract="m2403",
                    near_price=2780.0,
                    dom_contract="DCE.m2405",
                    dom_price=2790.0,
                    source="vendor_spot",
                    raw_symbol="豆粕",
                ),
            ]
        ),
        root / "alt" / "spot_basis.parquet",
    )
    _write_parquet(
        _basis_frame(
            [
                _basis_row(
                    DATES[0],
                    "rb",
                    spot_price=3490.0,
                    near_contract=None,
                    near_price=None,
                    dom_contract="SHFE.rb2405",
                    dom_price=3470.0,
                    source="vendor_project",
                    raw_symbol="螺纹钢",
                ),
                _basis_row(
                    DATES[1],
                    "rb",
                    spot_price=3510.0,
                    near_contract=None,
                    near_price=None,
                    dom_contract=None,
                    dom_price=None,
                    source="vendor_project",
                    raw_symbol="螺纹钢",
                ),
            ]
        ),
        root / "alt" / "project_basis.parquet",
    )
    _write_parquet(
        _receipt_frame(
            [
                # A published exchange zero is valid usable evidence.
                _receipt_row(DATES[0], "rb", 0.0, source="exchange_receipts"),
                _receipt_row(DATES[1], "rb", 120.0, source="exchange_receipts"),
                # Missing and negative receipts stay as evidence but do not cover.
                _receipt_row(DATES[2], "m", math.nan, source="exchange_receipts"),
                _receipt_row(DATES[3], "m", -5.0, source="exchange_receipts"),
                _receipt_row(DATES[0], "CF", 50.0, source="exchange_receipts"),
            ]
        ),
        root / "alt" / "warehouse_receipts.parquet",
    )

    report, gaps = publication.compute_coverage(root)
    assert report["target"]["valid_return_pairs"] == 12

    spot = report["series"]["spot_basis"]
    assert spot["rows"] == 3
    assert spot["dates"] == 2
    assert spot["symbols"] == 2
    assert spot["usable_rows"] == 2
    assert spot["missing_value_rows"] == 1
    assert spot["valid_pairs_expected"] == 12
    assert spot["valid_pairs_covered"] == 2
    assert spot["valid_pairs_missing"] == 10
    assert spot["coverage_pct"] == pytest.approx(200.0 / 12.0)
    spot_source = spot["by_source"]["vendor_spot"]
    assert spot_source["rows"] == 3
    assert spot_source["dates"] == 2
    assert spot_source["symbols"] == 2
    assert spot_source["usable_rows"] == 2
    assert spot_source["missing_value_rows"] == 1
    assert spot_source["valid_pairs_covered"] == 2
    assert spot_source["coverage_pct_of_valid_returns"] == pytest.approx(200.0 / 12.0)
    assert spot_source["share_of_series_coverage_pct"] == pytest.approx(100.0)
    assert spot["by_symbol"]["rb"]["rows"] == 2
    assert spot["by_symbol"]["rb"]["usable_rows"] == 1
    assert spot["by_symbol"]["rb"]["missing_value_rows"] == 1
    assert spot["by_symbol"]["rb"]["valid_pairs_covered"] == 1
    assert spot["by_symbol"]["rb"]["valid_pairs_missing"] == 3
    assert spot["by_symbol"]["rb"]["missing_dates"] == [
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
    ]
    spot_rb_gap = gaps.loc[gaps["series"].eq("spot_basis") & gaps["symbol"].eq("rb")].iloc[0]
    assert spot_rb_gap["start_date"] == "2024-01-03"
    assert spot_rb_gap["end_date"] == "2024-01-05"
    assert spot_rb_gap["missing_sessions"] == 3
    assert spot_rb_gap["expected_sessions"] == 4
    assert spot_rb_gap["coverage_pct"] == pytest.approx(25.0)
    assert spot_rb_gap["sources_observed"] == "vendor_spot"

    project = report["series"]["project_basis"]
    assert project["rows"] == 2
    assert project["dates"] == 2
    assert project["symbols"] == 1
    assert project["usable_rows"] == 1
    assert project["missing_value_rows"] == 1
    assert project["valid_pairs_covered"] == 1
    assert project["valid_pairs_missing"] == 11
    assert project["coverage_pct"] == pytest.approx(100.0 / 12.0)
    project_source = project["by_source"]["vendor_project"]
    assert project_source["rows"] == 2
    assert project_source["usable_rows"] == 1
    assert project_source["missing_value_rows"] == 1
    assert project_source["valid_pairs_covered"] == 1
    assert project["by_symbol"]["rb"]["rows"] == 2
    assert project["by_symbol"]["rb"]["usable_rows"] == 1
    assert project["by_symbol"]["rb"]["missing_value_rows"] == 1
    assert project["by_symbol"]["rb"]["valid_pairs_covered"] == 1

    receipts = report["series"]["warehouse_receipts"]
    assert receipts["rows"] == 5
    assert receipts["dates"] == 4
    assert receipts["symbols"] == 3
    assert receipts["usable_rows"] == 3
    assert receipts["missing_value_rows"] == 2
    assert receipts["valid_pairs_covered"] == 3
    assert receipts["valid_pairs_missing"] == 9
    assert receipts["coverage_pct"] == pytest.approx(25.0)
    receipts_source = receipts["by_source"]["exchange_receipts"]
    assert receipts_source["rows"] == 5
    assert receipts_source["dates"] == 4
    assert receipts_source["symbols"] == 3
    assert receipts_source["usable_rows"] == 3
    assert receipts_source["missing_value_rows"] == 2
    assert receipts_source["valid_pairs_covered"] == 3
    assert receipts_source["coverage_pct_of_valid_returns"] == pytest.approx(25.0)
    rb_receipts = receipts["by_symbol"]["rb"]
    assert rb_receipts["rows"] == 2
    assert rb_receipts["usable_rows"] == 2
    assert rb_receipts["missing_value_rows"] == 0
    assert rb_receipts["valid_pairs_covered"] == 2
    assert rb_receipts["missing_dates"] == ["2024-01-04", "2024-01-05"]
    m_receipts = receipts["by_symbol"]["m"]
    assert m_receipts["rows"] == 2
    assert m_receipts["usable_rows"] == 0
    assert m_receipts["missing_value_rows"] == 2
    assert m_receipts["valid_pairs_covered"] == 0
    assert m_receipts["missing_dates"] == [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
    ]
    m_gaps = gaps.loc[gaps["series"].eq("warehouse_receipts") & gaps["symbol"].eq("m")]
    assert len(m_gaps) == 1
    assert m_gaps.iloc[0]["start_date"] == "2024-01-02"
    assert m_gaps.iloc[0]["end_date"] == "2024-01-05"
    assert m_gaps.iloc[0]["missing_sessions"] == 4
    assert m_gaps.iloc[0]["coverage_pct"] == pytest.approx(0.0)


def _mutate_candidate(path: Path, mutator) -> None:
    frame = pd.read_parquet(path)
    mutator(frame)
    frame.to_parquet(path, index=False)


def _shift_dom_price(frame: pd.DataFrame) -> None:
    frame["dom_price"] = frame["dom_price"] + 10.0
    frame["dom_basis"] = frame["dom_price"] - frame["spot_price"]
    frame["dom_basis_rate"] = frame["dom_price"] / frame["spot_price"] - 1.0


@pytest.mark.parametrize(
    ("table", "mutator", "match"),
    [
        (
            "spot",
            lambda frame: frame.__setitem__(
                "dom_basis", frame["dom_basis"].abs() * (frame["dom_basis"] < 0)
            ),
            "signed dom basis",
        ),
        (
            "spot",
            lambda frame: frame.__setitem__(
                "available_at", frame["trade_date"] + EIGHTEEN + pd.Timedelta(seconds=1)
            ),
            "available_at exceeds",
        ),
        (
            "spot",
            lambda frame: frame.__setitem__(
                "dom_contract", frame["dom_contract"].where(frame["symbol"].ne("rb"), "hc2405")
            ),
            "does not match symbol",
        ),
        (
            "spot",
            lambda frame: frame.__setitem__("spot_price", 0.0),
            "invalid spot_price",
        ),
        (
            "project",
            _shift_dom_price,
            "dom_price differs",
        ),
        (
            "project",
            lambda frame: frame.__setitem__(
                "dom_contract",
                frame["dom_contract"].where(frame["symbol"].ne("rb"), "SHFE.rb2505"),
            ),
            "does not match real_returns",
        ),
    ],
)
def test_publish_rejects_invalid_basis_candidates_without_writing(
    tmp_path, table: str, mutator, match: str
) -> None:
    env = _build_publication_env(tmp_path)
    candidate = env["raw_root"] / "basis_built" / f"{table}_basis.parquet"
    _mutate_candidate(candidate, mutator)
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    spot_before = spot_path.read_bytes()
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    receipts_before = receipts_path.read_bytes()

    with pytest.raises(ValueError, match=match):
        publication.publish(env["root"], env["raw_root"], env["reports"])

    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


def test_publish_rejects_duplicate_basis_keys(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    candidate = env["raw_root"] / "basis_built" / "spot_basis.parquet"
    frame = pd.read_parquet(candidate)
    frame = pd.concat([frame, frame.iloc[[0]]], ignore_index=True)
    frame.to_parquet(candidate, index=False)
    spot_before = (env["root"] / "alt" / "spot_basis.parquet").read_bytes()
    with pytest.raises(ValueError, match="duplicate keys"):
        publication.publish(env["root"], env["raw_root"], env["reports"])
    assert (env["root"] / "alt" / "spot_basis.parquet").read_bytes() == spot_before
    assert not env["reports"].exists()


@pytest.mark.parametrize(
    ("mutator", "match"),
    [
        (lambda frame: frame.__setitem__("warehouse_receipt", -1.0), "invalid warehouse_receipt"),
        (
            lambda frame: frame.__setitem__(
                "available_at", frame["trade_date"] + EIGHTEEN + pd.Timedelta(seconds=1)
            ),
            "available_at exceeds",
        ),
    ],
)
def test_publish_rejects_invalid_receipts_candidates(tmp_path, mutator, match: str) -> None:
    env = _build_publication_env(tmp_path)
    candidate = env["raw_root"] / "dce_official" / "warehouse_receipts.parquet"
    _mutate_candidate(candidate, mutator)
    existing_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    before = existing_path.read_bytes()
    with pytest.raises(ValueError, match=match):
        publication.publish(env["root"], env["raw_root"], env["reports"])
    assert existing_path.read_bytes() == before
    assert not env["reports"].exists()


def test_publish_rejects_conflicting_receipt_overlap(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    d_candidate = env["raw_root"] / "receipts_extra" / "warehouse_receipts.parquet"

    def mutate(frame: pd.DataFrame) -> None:
        mask = frame["trade_date"].eq(DATES[1]) & frame["symbol"].eq("rb")
        frame.loc[mask, "warehouse_receipt"] = 121.0

    _mutate_candidate(d_candidate, mutate)
    existing_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    before = existing_path.read_bytes()
    with pytest.raises(ValueError, match="conflicting overlapping"):
        publication.publish(env["root"], env["raw_root"], env["reports"])
    assert existing_path.read_bytes() == before
    assert not env["reports"].exists()


def test_build_rolling_alt_refresh_preserves_receipts_extras() -> None:
    import build_rolling_alt as builder

    old = _receipt_frame(
        [
            _receipt_row(DATES[0], "rb", 100, source="legacy", receipt_chg=np.nan),
            _receipt_row(DATES[1], "rb", 120, source="legacy", receipt_chg=999.0),
            _receipt_row(DATES[0], "CF", 200, source="legacy", receipt_chg=np.nan),
        ]
    )
    new = _receipt_frame(
        [
            _receipt_row(DATES[0], "rb", 100, source="rebuilt", receipt_chg=np.nan),
            _receipt_row(DATES[1], "rb", 120, source="rebuilt", receipt_chg=np.nan),
            _receipt_row(DATES[2], "rb", 130, source="rebuilt", receipt_chg=np.nan),
        ]
    )
    merged = builder.merge_warehouse_receipt_history(old, new)
    assert len(merged) == 4
    assert not merged.duplicated(["trade_date", "symbol"]).any()
    by_key = merged.set_index(["trade_date", "symbol"])
    assert by_key.loc[(DATES[0], "CF"), "source"] == "legacy"
    assert by_key.loc[(DATES[0], "rb"), "source"] == "legacy"
    assert by_key.loc[(DATES[2], "rb"), "source"] == "rebuilt"
    rb = merged.loc[merged["symbol"].eq("rb")].sort_values("trade_date")
    assert np.isnan(rb["receipt_chg"].iloc[0])
    assert rb["receipt_chg"].iloc[1] == pytest.approx(20.0)
    assert rb["receipt_chg"].iloc[2] == pytest.approx(10.0)

    conflicting = _receipt_frame(
        [_receipt_row(DATES[1], "rb", 121, source="rebuilt", receipt_chg=np.nan)]
    )
    with pytest.raises(ValueError, match="Conflicting warehouse receipt"):
        builder.merge_warehouse_receipt_history(old, conflicting)


def _write_core_root(root: Path, frames) -> None:
    (root / "alt").mkdir(parents=True, exist_ok=True)
    for relative_path, frame in zip(
        (
            "signal_bars",
            "real_returns",
            "alt/term_structure",
            "alt/warehouse_receipts",
            "trading_costs",
        ),
        frames,
    ):
        frame.to_parquet(root / f"{relative_path}.parquet", index=False)


def _project_basis_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    for column in ("trade_date", "available_at"):
        frame[column] = pd.to_datetime(frame[column]).astype("datetime64[ns]")
    frame["symbol"] = frame["symbol"].astype("string")
    frame["dom_basis_rate"] = frame["dom_basis_rate"].astype("float64")
    return frame[["trade_date", "symbol", "dom_basis_rate", "available_at"]]


def test_phase3_context_project_basis_missing_and_18h_lock(tmp_path) -> None:
    frames = example_frames()
    root = tmp_path / "processed"
    root.mkdir()
    _write_core_root(root, frames)
    trade_dates = pd.DatetimeIndex(sorted(frames[0]["trade_date"].unique()))
    cutoff = pd.Timestamp("2022-06-30")
    pos = int(trade_dates.get_loc(cutoff))
    prev_trade = trade_dates[pos - 1]
    next_trade = trade_dates[pos + 1]

    missing = load_phase3_context(root, as_of_date=cutoff)
    assert missing.project_basis_rate.index.equals(missing.market.close.index)
    assert list(missing.project_basis_rate.columns) == list(missing.market.close.columns)
    assert str(missing.project_basis_rate.dtypes.unique()[0]) == "float64"
    assert missing.project_basis_rate.isna().all().all()

    _project_basis_frame(
        [
            {
                "trade_date": prev_trade,
                "symbol": "m",
                "dom_basis_rate": 0.02,
                "available_at": prev_trade + EIGHTEEN,
            },
            {
                "trade_date": cutoff,
                "symbol": "rb",
                "dom_basis_rate": -0.03,
                "available_at": cutoff + EIGHTEEN,
            },
            {
                "trade_date": cutoff,
                "symbol": "hc",
                "dom_basis_rate": 99.0,
                "available_at": cutoff + EIGHTEEN + pd.Timedelta(seconds=1),
            },
            {
                "trade_date": prev_trade,
                "symbol": "TA",
                "dom_basis_rate": -99.0,
                "available_at": prev_trade + EIGHTEEN + pd.Timedelta(seconds=1),
            },
            {
                "trade_date": next_trade,
                "symbol": "m",
                "dom_basis_rate": 77.0,
                "available_at": next_trade + EIGHTEEN,
            },
        ]
    ).to_parquet(root / "alt" / "project_basis.parquet", index=False)

    context = load_phase3_context(root, as_of_date=cutoff)
    assert context.project_basis_rate.index.equals(context.market.close.index)
    assert list(context.project_basis_rate.columns) == list(context.market.close.columns)
    assert context.project_basis_rate.loc[prev_trade, "m"] == pytest.approx(0.02)
    assert context.project_basis_rate.loc[cutoff, "rb"] == pytest.approx(-0.03)
    assert np.isnan(context.project_basis_rate.loc[cutoff, "hc"])
    assert np.isnan(context.project_basis_rate.loc[prev_trade, "TA"])
    assert not (context.project_basis_rate == 77.0).any().any()

    early = load_phase3_context(root, as_of_date="2022-06-30 15:15")
    assert np.isnan(early.project_basis_rate.loc[cutoff, "rb"])
    released = load_phase3_context(root, as_of_date="2022-06-30 18:00")
    assert released.project_basis_rate.loc[cutoff, "rb"] == pytest.approx(-0.03)


CS_SOURCE = "100ppi_news_benchmark_cs+rolling_real_returns_close_raw"


def _append_cs_truth(env: dict) -> None:
    truth_path = env["root"] / "real_returns.parquet"
    truth = pd.read_parquet(truth_path)
    extra = pd.DataFrame(
        [
            {
                "trade_date": DATES[0],
                "symbol": "cs",
                "dominant_contract": "DCE.cs2501",
                "close_raw": 2300.0,
                "return_status": "ok",
            },
            {
                "trade_date": DATES[1],
                "symbol": "cs",
                "dominant_contract": "DCE.cs2501",
                "close_raw": 2310.0,
                "return_status": "ok",
            },
        ]
    )
    extra["trade_date"] = extra["trade_date"].astype("datetime64[ns]")
    for column in ("symbol", "dominant_contract", "return_status"):
        extra[column] = extra[column].astype("string")
    _write_parquet(pd.concat([truth, extra], ignore_index=True), truth_path)


def _extra_cs_rows() -> list[dict]:
    return [
        _basis_row(
            DATES[0],
            "cs",
            spot_price=2400.0,
            near_contract=None,
            near_price=None,
            dom_contract="DCE.cs2501",
            dom_price=2300.0,
            source=CS_SOURCE,
            raw_symbol="玉米淀粉",
        ),
        _basis_row(
            DATES[1],
            "cs",
            spot_price=2410.0,
            near_contract=None,
            near_price=None,
            dom_contract="DCE.cs2501",
            dom_price=2310.0,
            source=CS_SOURCE,
            raw_symbol="玉米淀粉",
        ),
    ]


def _write_extra_project_basis(env: dict, rows: list[dict]) -> Path:
    path = env["raw_root"] / "extra_spot" / "project_basis.parquet"
    _write_parquet(_basis_frame(rows), path)
    return path


def test_publish_integrates_extra_spot_project_basis_new_keys_only(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    _append_cs_truth(env)
    extra_rows = [
        *_extra_cs_rows(),
        # Same key/values as primary project input: primary source/raw must win.
        _basis_row(
            DATES[1],
            "rb",
            spot_price=3510.0,
            near_contract=None,
            near_price=None,
            dom_contract="SHFE.rb2405",
            dom_price=3490.0,
            source="extra_overlap_must_not_replace",
            raw_symbol="其他螺纹",
        ),
        # New key that matches ordinary spot_basis must be accepted.
        _basis_row(
            DATES[0],
            "rb",
            spot_price=3490.0,
            near_contract=None,
            near_price=None,
            dom_contract="SHFE.rb2405",
            dom_price=3470.0,
            source="extra_spot_rb",
            raw_symbol="螺纹钢",
        ),
    ]
    _write_extra_project_basis(env, extra_rows)

    summary = publication.publish(env["root"], env["raw_root"], env["reports"])

    assert summary["published"] is True
    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet").set_index(
        ["trade_date", "symbol"]
    )
    assert len(project) == 6
    assert project.loc[(DATES[0], "cs"), "source"] == CS_SOURCE
    assert project.loc[(DATES[0], "cs"), "dom_contract"] == "DCE.cs2501"
    assert project.loc[(DATES[0], "cs"), "spot_price"] == pytest.approx(2400.0)
    assert project.loc[(DATES[0], "cs"), "dom_basis"] == pytest.approx(-100.0)
    assert project.loc[(DATES[0], "cs"), "dom_basis_rate"] == pytest.approx(2300.0 / 2400.0 - 1.0)
    assert project.loc[(DATES[1], "rb"), "source"] == (
        "100ppi_sf_day+rolling_real_returns_close_raw"
    )
    assert project.loc[(DATES[1], "rb"), "raw_symbol"] == "螺纹钢"
    assert project.loc[(DATES[0], "rb"), "source"] == "extra_spot_rb"
    assert project.loc[(DATES[0], "rb"), "spot_price"] == pytest.approx(3490.0)
    assert "extra_overlap_must_not_replace" not in set(project["source"])
    report = json.loads(
        (env["reports"] / publication.COVERAGE_JSON_NAME).read_text(encoding="utf-8")
    )
    assert CS_SOURCE in report["series"]["project_basis"]["by_source"]


def test_publish_rejects_conflicting_extra_project_basis_overlap(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    _write_extra_project_basis(
        env,
        [
            _basis_row(
                DATES[1],
                "rb",
                spot_price=3520.0,
                near_contract=None,
                near_price=None,
                dom_contract="SHFE.rb2405",
                dom_price=3490.0,
                source="extra_conflict",
                raw_symbol="螺纹钢",
            )
        ],
    )
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    spot_before = spot_path.read_bytes()
    receipts_before = receipts_path.read_bytes()

    with pytest.raises(ValueError, match="conflicting extra observation"):
        publication.publish(env["root"], env["raw_root"], env["reports"], dry_run=True)

    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


def test_publish_rejects_duplicate_extra_project_basis_keys(tmp_path) -> None:
    env = _build_publication_env(tmp_path)
    _append_cs_truth(env)
    extra_path = _write_extra_project_basis(env, _extra_cs_rows())
    frame = pd.read_parquet(extra_path)
    pd.concat([frame, frame.iloc[[0]]], ignore_index=True).to_parquet(extra_path, index=False)

    with pytest.raises(ValueError, match="duplicate keys"):
        publication.publish(env["root"], env["raw_root"], env["reports"], dry_run=True)

    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


def _set_first_row_spot(frame: pd.DataFrame, value: float) -> None:
    mask = frame["trade_date"].eq(DATES[1]) & frame["symbol"].eq("rb")
    frame.loc[mask, "spot_price"] = value
    frame.loc[mask, "dom_basis"] = frame.loc[mask, "dom_price"] - frame.loc[mask, "spot_price"]
    frame.loc[mask, "dom_basis_rate"] = (
        frame.loc[mask, "dom_price"] / frame.loc[mask, "spot_price"] - 1.0
    )


def test_publish_rejects_spot_price_mismatch_between_spot_and_project(
    tmp_path,
) -> None:
    env = _build_publication_env(tmp_path)
    candidate = env["raw_root"] / "basis_built" / "project_basis.parquet"
    _mutate_candidate(candidate, lambda frame: _set_first_row_spot(frame, 3520.0))

    with pytest.raises(ValueError, match="spot_price mismatch"):
        publication.publish(env["root"], env["raw_root"], env["reports"], dry_run=True)

    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


def test_publish_rejects_extra_spot_price_mismatch_with_spot_basis(
    tmp_path,
) -> None:
    env = _build_publication_env(tmp_path)
    _write_extra_project_basis(
        env,
        [
            _basis_row(
                DATES[0],
                "rb",
                spot_price=3480.0,
                near_contract=None,
                near_price=None,
                dom_contract="SHFE.rb2405",
                dom_price=3470.0,
                source="extra_spot_mismatch",
                raw_symbol="螺纹钢",
            )
        ],
    )

    with pytest.raises(ValueError, match="spot_price mismatch"):
        publication.publish(env["root"], env["raw_root"], env["reports"], dry_run=True)

    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


@pytest.mark.parametrize(
    ("mutator", "match"),
    [
        (lambda frame: frame.__setitem__("source", ""), "empty source"),
        (
            lambda frame: frame.__setitem__(
                "available_at", frame["trade_date"] + pd.Timedelta(hours=17)
            ),
            "availability lock",
        ),
        (
            lambda frame: frame.__setitem__("dom_basis_rate", np.inf),
            "non-finite",
        ),
        (_shift_dom_price, "dom_price differs"),
        (
            lambda frame: frame.__setitem__("dom_contract", "DCE.cs2505"),
            "does not match real_returns",
        ),
    ],
)
def test_publish_dry_run_rejects_malformed_extra_project_basis(
    tmp_path, mutator, match: str
) -> None:
    env = _build_publication_env(tmp_path)
    _append_cs_truth(env)
    extra_path = _write_extra_project_basis(env, _extra_cs_rows())
    _mutate_candidate(extra_path, mutator)
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    spot_before = spot_path.read_bytes()
    receipts_before = receipts_path.read_bytes()

    with pytest.raises(ValueError, match=match):
        publication.publish(env["root"], env["raw_root"], env["reports"], dry_run=True)

    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


_SUPERSEDE_DOMINANT = {
    "PK": "CZCE.PK405",
    "ao": "SHFE.ao2405",
    "nr": "INE.nr2405",
    "b": "DCE.b2405",
}
_SUPERSEDE_CLOSES = {
    "PK": [8900.0, 8920.0, 8940.0, 8960.0],
    "ao": [3200.0, 3220.0, 3240.0, 3260.0],
    "nr": [12000.0, 12050.0, 12100.0, 12150.0],
    "b": [3800.0, 3820.0, 3840.0, 3860.0],
}
_SUPERSEDE_SPOTS = {
    "PK": [8960.0, 8980.0, 9000.0, 9020.0],
    "ao": [3260.0, 3280.0, 3300.0, 3320.0],
    "nr": [12100.0, 12150.0, 12200.0, 12250.0],
    "b": [3860.0, 3880.0, 3900.0, 3920.0],
}


def _append_supersede_truth(
    env: dict, symbols: tuple[str, ...] = ("PK", "ao", "nr", "b")
) -> None:
    truth_path = env["root"] / "real_returns.parquet"
    truth = pd.read_parquet(truth_path)
    rows = []
    for symbol in symbols:
        for pos, day in enumerate(DATES):
            rows.append(
                {
                    "trade_date": day,
                    "symbol": symbol,
                    "dominant_contract": _SUPERSEDE_DOMINANT[symbol],
                    "close_raw": _SUPERSEDE_CLOSES[symbol][pos],
                    "return_status": "ok",
                }
            )
    extra = pd.DataFrame(rows)
    extra["trade_date"] = extra["trade_date"].astype("datetime64[ns]")
    for column in ("symbol", "dominant_contract", "return_status"):
        extra[column] = extra[column].astype("string")
    _write_parquet(pd.concat([truth, extra], ignore_index=True), truth_path)


def _sup_basis_row(
    symbol: str,
    pos: int,
    *,
    source: str,
    spot_price: float | None = None,
    raw_symbol: str | None = None,
    dom_contract: str | None = None,
) -> dict:
    return _basis_row(
        DATES[pos],
        symbol,
        spot_price=_SUPERSEDE_SPOTS[symbol][pos] if spot_price is None else spot_price,
        near_contract=None,
        near_price=None,
        dom_contract=_SUPERSEDE_DOMINANT[symbol] if dom_contract is None else dom_contract,
        dom_price=_SUPERSEDE_CLOSES[symbol][pos],
        source=source,
        raw_symbol=raw_symbol or symbol,
    )


def _write_basis(env: dict, path: Path, rows: list[dict]) -> Path:
    _write_parquet(_basis_frame(rows), path)
    return path


def _write_ths_spotmap(
    env: dict, rows: list[dict], audit: dict | None = None
) -> Path:
    path = (
        env["raw_root"]
        / "spot8"
        / "ths_spotmap"
        / "approved_project_basis.parquet"
    )
    _write_basis(env, path, rows)
    if audit is not None:
        (path.parent / "approved_audit.json").write_text(
            json.dumps(audit, ensure_ascii=False), encoding="utf-8"
        )
    return path


def _build_supersede_env(tmp_path: Path) -> dict:
    env = _build_publication_env(tmp_path)
    _append_supersede_truth(env)
    return env


def test_publish_additive_ths_spotmap_merge_for_b_exact_match(tmp_path) -> None:
    env = _build_supersede_env(tmp_path)
    _write_basis(
        env,
        env["raw_root"] / "spot8" / "verified" / "project_basis.parquet",
        [
            _sup_basis_row("b", 1, source="spot8_b_verified", raw_symbol="豆二"),
            _sup_basis_row("b", 2, source="spot8_b_verified", raw_symbol="豆二"),
        ],
    )
    _write_ths_spotmap(
        env,
        [
            _sup_basis_row("b", 0, source="ths_spotmap_b", raw_symbol="进口大豆"),
            # Exact numeric overlap with spot8 keeps the primary spot8 row.
            _sup_basis_row("b", 1, source="ths_spotmap_b", raw_symbol="进口大豆"),
        ],
    )

    summary = publication.publish(
        env["root"], env["raw_root"], env["reports"], log=lambda _: None
    )

    assert summary["published"] is True
    assert "superseded_spot8" not in summary
    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet")
    assert not project.duplicated(["trade_date", "symbol"]).any()
    assert len(project) == 6
    b_rows = project.loc[project["symbol"].eq("b")].set_index("trade_date")
    assert set(b_rows.index) == set(DATES[:3])
    assert b_rows.loc[DATES[0], "source"] == "ths_spotmap_b"
    assert b_rows.loc[DATES[1], "source"] == "spot8_b_verified"
    assert b_rows.loc[DATES[2], "source"] == "spot8_b_verified"
    assert b_rows.loc[DATES[0], "spot_price"] == pytest.approx(
        _SUPERSEDE_SPOTS["b"][0]
    )
    assert b_rows.loc[DATES[1], "spot_price"] == pytest.approx(
        _SUPERSEDE_SPOTS["b"][1]
    )


def test_publish_additive_ths_spotmap_merge_for_b_conflict_fails(tmp_path) -> None:
    env = _build_supersede_env(tmp_path)
    _write_basis(
        env,
        env["raw_root"] / "spot8" / "verified" / "project_basis.parquet",
        [_sup_basis_row("b", 1, source="spot8_b_verified", raw_symbol="豆二")],
    )
    _write_ths_spotmap(
        env,
        [
            _sup_basis_row(
                "b",
                1,
                source="ths_spotmap_b",
                spot_price=_SUPERSEDE_SPOTS["b"][1] + 0.5,
                raw_symbol="进口大豆",
            )
        ],
    )
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    spot_before = spot_path.read_bytes()

    with pytest.raises(ValueError, match="conflicting extra observation"):
        publication.publish(
            env["root"],
            env["raw_root"],
            env["reports"],
            dry_run=True,
            log=lambda _: None,
        )

    assert spot_path.read_bytes() == spot_before
    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


def test_publish_supersedes_spot8_rows_for_pk_ao_nr_preserving_others(tmp_path) -> None:
    env = _build_supersede_env(tmp_path)
    _write_basis(
        env,
        env["root"] / "alt" / "project_basis.parquet",
        [
            _sup_basis_row("PK", 0, source="spot8_PK_legacy"),
            _sup_basis_row("ao", 0, source="spot8_ao_legacy"),
            _sup_basis_row("nr", 0, source="spot8_nr_legacy"),
            _sup_basis_row("b", 0, source="spot8_b_legacy"),
        ],
    )
    _write_basis(
        env,
        env["raw_root"] / "spot8" / "verified" / "project_basis.parquet",
        [
            _sup_basis_row("PK", 0, source="spot8_PK_verified"),
            _sup_basis_row("PK", 1, source="spot8_PK_verified"),
            _sup_basis_row("ao", 0, source="spot8_ao_verified"),
            _sup_basis_row("ao", 1, source="spot8_ao_verified"),
            _sup_basis_row("nr", 0, source="spot8_nr_verified"),
            _sup_basis_row("nr", 1, source="spot8_nr_verified"),
            _sup_basis_row("b", 1, source="spot8_b_verified"),
            _sup_basis_row("b", 2, source="spot8_b_verified"),
        ],
    )
    _write_ths_spotmap(
        env,
        [
            _sup_basis_row(symbol, pos, source=f"ths_spotmap_{symbol}")
            for symbol in ("PK", "ao", "nr")
            for pos in (0, 1, 2)
        ],
        audit={"supersede_spot8_symbols": ["PK", "ao", "nr"]},
    )

    summary = publication.publish(
        env["root"], env["raw_root"], env["reports"], log=lambda _: None
    )

    assert summary["published"] is True
    assert summary["superseded_spot8"] == {
        "symbols": ["PK", "ao", "nr"],
        "dropped_existing_spot8_rows": 3,
        "dropped_incoming_spot8_rows": 6,
    }
    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet")
    assert not project.duplicated(["trade_date", "symbol"]).any()
    assert len(project) == 15
    for symbol in ("PK", "ao", "nr"):
        rows = project.loc[project["symbol"].eq(symbol)]
        assert set(rows["trade_date"]) == set(DATES[:3])
        assert set(rows["source"]) == {f"ths_spotmap_{symbol}"}
        assert not rows["source"].str.startswith("spot8_").any()
    b_rows = project.loc[project["symbol"].eq("b")].set_index("trade_date")
    assert set(b_rows.index) == set(DATES[:3])
    assert b_rows.loc[DATES[0], "source"] == "spot8_b_legacy"
    assert b_rows.loc[DATES[1], "source"] == "spot8_b_verified"
    assert b_rows.loc[DATES[2], "source"] == "spot8_b_verified"
    remaining = project.loc[project["symbol"].isin(["rb", "m", "CF"])]
    assert len(remaining) == 3
    assert set(remaining["symbol"]) == {"rb", "m", "CF"}


def test_publish_refuses_to_supersede_non_spot8_primary_source(tmp_path) -> None:
    env = _build_supersede_env(tmp_path)
    _write_basis(
        env,
        env["root"] / "alt" / "project_basis.parquet",
        [
            _sup_basis_row(
                "PK",
                0,
                source="100ppi_sf_day+rolling_real_returns_close_raw",
            )
        ],
    )
    _write_ths_spotmap(
        env,
        [_sup_basis_row("PK", 0, source="ths_spotmap_PK")],
    )
    project_path = env["root"] / "alt" / "project_basis.parquet"
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    project_before = project_path.read_bytes()
    spot_before = spot_path.read_bytes()
    receipts_before = receipts_path.read_bytes()

    with pytest.raises(ValueError, match="refusing to supersede non-spot8 primary data"):
        publication.publish(
            env["root"],
            env["raw_root"],
            env["reports"],
            supersede_spot8_symbols=["PK"],
            log=lambda _: None,
        )

    assert project_path.read_bytes() == project_before
    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    assert not env["reports"].exists()


def test_publish_supersede_is_idempotent_on_repeat(tmp_path) -> None:
    env = _build_supersede_env(tmp_path)
    _write_basis(
        env,
        env["root"] / "alt" / "project_basis.parquet",
        [
            _sup_basis_row("PK", 0, source="spot8_PK_legacy"),
            _sup_basis_row("ao", 0, source="spot8_ao_legacy"),
        ],
    )
    _write_basis(
        env,
        env["raw_root"] / "spot8" / "verified" / "project_basis.parquet",
        [
            _sup_basis_row("PK", 0, source="spot8_PK_verified"),
            _sup_basis_row("PK", 1, source="spot8_PK_verified"),
            _sup_basis_row("ao", 0, source="spot8_ao_verified"),
            _sup_basis_row("ao", 1, source="spot8_ao_verified"),
        ],
    )
    _write_ths_spotmap(
        env,
        [
            _sup_basis_row(symbol, pos, source=f"ths_spotmap_{symbol}")
            for symbol in ("PK", "ao")
            for pos in (0, 1, 2)
        ],
        audit={"supersede_spot8_symbols": ["PK", "ao"]},
    )

    first_summary = publication.publish(
        env["root"], env["raw_root"], env["reports"], log=lambda _: None
    )
    project_path = env["root"] / "alt" / "project_basis.parquet"
    first = pd.read_parquet(project_path)
    assert first_summary["published"] is True
    assert first_summary["superseded_spot8"] == {
        "symbols": ["PK", "ao"],
        "dropped_existing_spot8_rows": 2,
        "dropped_incoming_spot8_rows": 4,
    }
    assert len(first) == 9

    second_summary = publication.publish(
        env["root"], env["raw_root"], env["reports"], log=lambda _: None
    )
    second = pd.read_parquet(project_path)
    assert second_summary["published"] is True
    assert second_summary["superseded_spot8"] == {
        "symbols": ["PK", "ao"],
        "dropped_existing_spot8_rows": 0,
        "dropped_incoming_spot8_rows": 4,
    }
    assert len(second) == len(first) == 9
    assert second.equals(first)
    for symbol in ("PK", "ao"):
        rows = second.loc[second["symbol"].eq(symbol)]
        assert len(rows) == 3
        assert set(rows["source"]) == {f"ths_spotmap_{symbol}"}
    assert (env["reports"] / publication.COVERAGE_JSON_NAME).is_file()


def test_publish_supersede_leaves_spot_basis_and_warehouse_receipts_untouched(
    tmp_path,
) -> None:
    env = _build_supersede_env(tmp_path)
    (env["raw_root"] / "basis_built" / "spot_basis.parquet").unlink()
    for folder in ("dce_official", "receipts_extra"):
        candidate = env["raw_root"] / folder / "warehouse_receipts.parquet"
        if candidate.exists():
            candidate.unlink()
    _write_ths_spotmap(
        env,
        [
            _sup_basis_row("PK", 0, source="ths_spotmap_PK"),
            _sup_basis_row("PK", 1, source="ths_spotmap_PK"),
        ],
        audit={"supersede_spot8_symbols": ["PK"]},
    )
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    receipts_path = env["root"] / "alt" / "warehouse_receipts.parquet"
    spot_before = spot_path.read_bytes()
    receipts_before = receipts_path.read_bytes()

    summary = publication.publish(
        env["root"], env["raw_root"], env["reports"], log=lambda _: None
    )

    assert [item["table"] for item in summary["planned"]] == ["project_basis"]
    assert summary["superseded_spot8"] == {
        "symbols": ["PK"],
        "dropped_existing_spot8_rows": 0,
        "dropped_incoming_spot8_rows": 0,
    }
    assert spot_path.read_bytes() == spot_before
    assert receipts_path.read_bytes() == receipts_before
    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet")
    assert set(project.loc[project["symbol"].eq("PK"), "source"]) == {"ths_spotmap_PK"}


@pytest.mark.parametrize(
    ("symbol", "conflict_target", "match"),
    [
        ("rb", "none", "ineligible"),
        ("CJ", "none", "missing from ths_spotmap"),
        ("PK", "spot_basis", "present in spot_basis"),
        ("PK", "basis_built", "present in basis_built/project_basis"),
        ("PK", "extra_spot", "present in extra_spot/project_basis"),
    ],
)
def test_publish_validates_supersede_symbols(
    tmp_path, symbol: str, conflict_target: str, match: str
) -> None:
    env = _build_supersede_env(tmp_path)
    if symbol == "rb":
        ths_rows = [
            _basis_row(
                DATES[0],
                "rb",
                spot_price=3490.0,
                near_contract=None,
                near_price=None,
                dom_contract="SHFE.rb2405",
                dom_price=3470.0,
                source="ths_spotmap_rb",
                raw_symbol="螺纹钢",
            )
        ]
    else:
        ths_rows = [_sup_basis_row("PK", 0, source="ths_spotmap_PK")]
    _write_ths_spotmap(env, ths_rows)

    if conflict_target == "spot_basis":
        spot_path = env["root"] / "alt" / "spot_basis.parquet"
        existing = pd.read_parquet(spot_path)
        extra_spot = _basis_frame(
            [
                _basis_row(
                    DATES[0],
                    "PK",
                    spot_price=_SUPERSEDE_SPOTS["PK"][0],
                    near_contract=None,
                    near_price=None,
                    dom_contract="CZCE.PK405",
                    dom_price=_SUPERSEDE_CLOSES["PK"][0],
                    source="legacy_spot_pk",
                    raw_symbol="花生",
                )
            ]
        )
        _write_parquet(pd.concat([existing, extra_spot], ignore_index=True), spot_path)
    elif conflict_target == "basis_built":
        project_candidate = env["raw_root"] / "basis_built" / "project_basis.parquet"
        existing = pd.read_parquet(project_candidate)
        extra_project = _basis_frame(
            [_sup_basis_row("PK", 0, source="100ppi_sf_day+rolling_real_returns_close_raw")]
        )
        _write_parquet(pd.concat([existing, extra_project], ignore_index=True), project_candidate)
    elif conflict_target == "extra_spot":
        _write_basis(
            env,
            env["raw_root"] / "extra_spot" / "project_basis.parquet",
            [_sup_basis_row("PK", 0, source="extra_spot_pk")],
        )

    with pytest.raises(ValueError, match=match):
        publication.publish(
            env["root"],
            env["raw_root"],
            env["reports"],
            dry_run=True,
            supersede_spot8_symbols=[symbol],
            log=lambda _: None,
        )

    assert not env["reports"].exists()


def test_main_accepts_supersede_spot8_symbols_cli_option(tmp_path, capsys) -> None:
    env = _build_supersede_env(tmp_path)
    _write_ths_spotmap(
        env,
        [_sup_basis_row("PK", 0, source="ths_spotmap_PK")],
    )

    code = publication.main(
        [
            "--basis",
            "--dry-run",
            "--root",
            str(env["root"]),
            "--raw-root",
            str(env["raw_root"]),
            "--reports-dir",
            str(env["reports"]),
            "--supersede-spot8-symbols",
            "PK",
        ]
    )

    assert code == 0
    output = capsys.readouterr().out
    summary = json.loads(output[output.index("{") :])
    assert summary["dry_run"] is True
    assert summary["superseded_spot8"] == {
        "symbols": ["PK"],
        "dropped_existing_spot8_rows": 0,
        "dropped_incoming_spot8_rows": 0,
    }


def test_publish_supersede_refuses_uncovered_existing_or_incoming_spot8_dates(
    tmp_path,
) -> None:
    env = _build_supersede_env(tmp_path)
    _write_basis(
        env,
        env["root"] / "alt" / "project_basis.parquet",
        [
            _sup_basis_row("nr", 0, source="spot8_nr_legacy"),
            _sup_basis_row("nr", 1, source="spot8_nr_legacy"),
        ],
    )
    _write_ths_spotmap(
        env,
        [_sup_basis_row("nr", 0, source="ths_spotmap_nr_泰国")],
        audit={"supersede_spot8_symbols": ["nr"]},
    )
    with pytest.raises(ValueError, match="without replacement"):
        publication.publish(
            env["root"], env["raw_root"], env["reports"], dry_run=True, log=lambda _: None
        )

    # Also verify incoming spot8 dates uncovered by ths_spotmap are rejected.
    env2 = _build_supersede_env(tmp_path / "incoming_uncovered")
    _write_basis(
        env2,
        env2["raw_root"] / "spot8" / "verified" / "project_basis.parquet",
        [
            _sup_basis_row("nr", 0, source="spot8_nr_verified"),
            _sup_basis_row("nr", 2, source="spot8_nr_verified"),
        ],
    )
    _write_ths_spotmap(
        env2,
        [_sup_basis_row("nr", 0, source="ths_spotmap_nr_泰国")],
        audit={"supersede_spot8_symbols": ["nr"]},
    )
    with pytest.raises(ValueError, match="without replacement"):
        publication.publish(
            env2["root"], env2["raw_root"], env2["reports"], dry_run=True, log=lambda _: None
        )


def test_publish_validates_ths_spotmap_source_prefix_and_audit_binding(tmp_path) -> None:
    env = _build_supersede_env(tmp_path)
    _write_ths_spotmap(
        env,
        [_sup_basis_row("PK", 0, source="arbitrary_non_ths_source")],
        audit={"supersede_spot8_symbols": ["PK"]},
    )
    with pytest.raises(ValueError, match="source must start with 'ths_spotmap_'"):
        publication.publish(
            env["root"], env["raw_root"], env["reports"], dry_run=True, log=lambda _: None
        )

    env2 = _build_supersede_env(tmp_path / "sha_mismatch")
    _write_ths_spotmap(
        env2,
        [_sup_basis_row("PK", 0, source="ths_spotmap_PK_临沂")],
        audit={
            "verified_ok": True,
            "rows": 1,
            "parquet_sha256": "0" * 64,
            "supersede_spot8_symbols": ["PK"],
        },
    )
    with pytest.raises(ValueError, match="parquet_sha256 mismatch"):
        publication.publish(
            env2["root"], env2["raw_root"], env2["reports"], dry_run=True, log=lambda _: None
        )

    env3 = _build_supersede_env(tmp_path / "rows_mismatch")
    _write_ths_spotmap(
        env3,
        [_sup_basis_row("PK", 0, source="ths_spotmap_PK_临沂")],
        audit={
            "verified_ok": True,
            "rows": 99,
            "supersede_spot8_symbols": ["PK"],
        },
    )
    with pytest.raises(ValueError, match="audit rows"):
        publication.publish(
            env3["root"], env3["raw_root"], env3["reports"], dry_run=True, log=lambda _: None
        )


def test_publish_ths_spotmap_keeps_spot_basis_values_unchanged_with_basis_built_present(
    tmp_path,
) -> None:
    env = _build_supersede_env(tmp_path)
    # Baseline publish first so basis_built/spot_basis.parquet is already synced.
    baseline = publication.publish(
        env["root"], env["raw_root"], env["reports"], basis=True, receipts=False, log=lambda _: None
    )
    assert baseline["published"] is True
    spot_path = env["root"] / "alt" / "spot_basis.parquet"
    spot_before = pd.read_parquet(spot_path)

    _write_ths_spotmap(
        env,
        [_sup_basis_row("PK", 0, source="ths_spotmap_PK_临沂")],
        audit={"supersede_spot8_symbols": ["PK"]},
    )
    summary = publication.publish(
        env["root"], env["raw_root"], env["reports"], basis=True, receipts=False, log=lambda _: None
    )

    assert summary["published"] is True
    spot_after = pd.read_parquet(spot_path)
    assert spot_after.equals(spot_before)
    assert not spot_after["source"].str.startswith("ths_spotmap_").any()
