"""Offline tests for spot8 quote ingestion and optional publisher integration."""

from __future__ import annotations

import json
import math
import sys
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

from alphaforge.data.schemas import SPOT_BASIS_SCHEMA

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import build_spot8_basis as spot8  # noqa: E402
import publish_rolling_alt as publication  # noqa: E402

DATES = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"])
EIGHTEEN = pd.Timedelta(hours=18)
CS_SOURCE = "100ppi_news_benchmark_cs+rolling_real_returns_close_raw"
B_SOURCE = "100ppi_sf_day+rolling_real_returns_close_raw"


def _write_parquet(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False)


def _truth_row(
    day: str,
    symbol: str,
    contract: str,
    close: float,
    *,
    status: str = "ok",
) -> dict:
    return {
        "trade_date": day,
        "symbol": symbol,
        "dominant_contract": contract,
        "close_raw": close,
        "return_status": status,
    }


def _truth_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    frame["trade_date"] = pd.to_datetime(frame["trade_date"]).astype("datetime64[ns]")
    frame["symbol"] = frame["symbol"].astype("string")
    frame["dominant_contract"] = frame["dominant_contract"].astype("string")
    frame["close_raw"] = pd.to_numeric(frame["close_raw"], errors="coerce").astype("float64")
    if "return_status" in frame.columns:
        frame["return_status"] = frame["return_status"].astype("string")
    return frame


def _write_evidence(project_root: Path, relative: str) -> str:
    path = project_root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("<html>cached public quote evidence</html>", encoding="utf-8")
    return relative


def _quote_row(
    symbol: str,
    trade_date: str,
    spot_price: str | float,
    unit: str,
    published_at: str,
    source: str,
    *,
    evidence: str,
    grade: str = "declared grade",
    location: str = "declared location",
    tax: str = "declared tax",
    url: str = "https://example.test/quote",
) -> dict:
    return {
        "symbol": symbol,
        "trade_date": trade_date,
        "spot_price": str(spot_price),
        "unit": unit,
        "published_at": published_at,
        "source": source,
        "url": url,
        "grade": grade,
        "location": location,
        "tax": tax,
        "evidence": evidence,
    }


def _write_quotes(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(rows, columns=list(spot8.REQUIRED_QUOTE_COLUMNS))
    frame.to_csv(path, index=False, lineterminator="\n")


def _make_build_env(tmp_path: Path) -> dict:
    spot8_root = tmp_path / "data" / "raw" / "rolling" / "spot8"
    ev_agri = _write_evidence(tmp_path, "data/raw/rolling/spot8/agri/cache/ev_agri.html")
    ev_metals = _write_evidence(
        tmp_path, "data/raw/rolling/spot8/metals/cache/ev_metals.html"
    )
    ev_bonded = _write_evidence(
        tmp_path, "data/raw/rolling/spot8/bonded/cache/ev_bonded.html"
    )
    real_returns_path = tmp_path / "data" / "processed" / "rolling" / "real_returns.parquet"
    truth = _truth_frame(
        [
            _truth_row("2024-01-02", "AP", "CZCE.AP405", 8480.0),
            _truth_row("2024-01-03", "AP", "CZCE.AP405", 8510.0),
            _truth_row("2024-01-04", "AP", "CZCE.AP405", 8530.0),
            _truth_row("2024-01-05", "AP", "CZCE.AP405", 8540.0),
            _truth_row("2024-01-08", "AP", "CZCE.AP405", 8550.0),
            _truth_row("2024-01-02", "ao", "SHFE.ao2405", 3250.0),
            _truth_row("2024-01-04", "ao", "SHFE.ao2405", 0.0),
            _truth_row("2024-01-05", "ao", "SHFE.ao2405", 3260.0),
            _truth_row("2024-01-02", "sc", "INE.sc2405", 565.0),
            _truth_row("2024-01-03", "sc", "SHFE.sc2403", 566.0),
            _truth_row("2024-01-04", "sc", "INE.sc2405", 567.0),
            _truth_row("2024-01-05", "sc", "INE.sc2405", 568.0),
        ]
    )
    _write_parquet(truth, real_returns_path)

    agri_rows = [
        _quote_row(
            "AP",
            "2024-01-02",
            8500,
            "CNY/t",
            "2024-01-02 09:30:00",
            "test_agri_AP",
            evidence=ev_agri,
            grade="红富士80一二级",
            location="山东栖霞",
            tax="含税",
        ),
        _quote_row(
            "AP",
            "2024-01-03",
            8520,
            "CNY/t",
            "2024-01-03 18:00:00",
            "test_agri_AP",
            evidence=ev_agri,
            grade="红富士80一二级",
            location="山东栖霞",
            tax="含税",
        ),
        # Duplicate symbol/trade_date: both rows must be rejected.
        _quote_row(
            "AP", "2024-01-04", 8530, "CNY/t", "2024-01-04 10:00:00", "dup",
            evidence=ev_agri
        ),
        _quote_row(
            "AP", "2024-01-04", 8530, "CNY/t", "2024-01-04 11:00:00", "dup",
            evidence=ev_agri
        ),
        _quote_row(
            "AP", "2024-01-05", 8540, "CNY/t", "", "test_agri_AP", evidence=ev_agri
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/t",
            "2024-01-05 8:30:00",
            "test_agri_AP",
            evidence=ev_agri,
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/t",
            "2024-01-05 18:00:01",
            "test_agri_AP",
            evidence=ev_agri,
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/t",
            "2024-01-04 10:00:00",
            "test_agri_AP",
            evidence=ev_agri,
        ),
        _quote_row(
            "AP", "2024-01-05", 0, "CNY/t", "2024-01-05 10:00:00", "test_agri_AP",
            evidence=ev_agri
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/ton",
            "2024-01-05 10:00:00",
            "test_agri_AP",
            evidence=ev_agri,
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/t",
            "2024-01-05 10:00:00",
            "test_agri_AP",
            evidence="data/raw/rolling/spot8/agri/cache/missing.html",
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/t",
            "2024-01-05 10:00:00",
            "test_agri_AP",
            evidence="data/raw/other.html",
        ),
        _quote_row(
            "AP",
            "2024-01-05",
            8540,
            "CNY/t",
            "2024-01-05 10:00:00",
            "test_agri_AP",
            evidence="data/raw/rolling/spot8/agri/../metals/cache/ev_metals.html",
        ),
        _quote_row(
            "AP",
            "2017-12-01",
            8000,
            "CNY/t",
            "2017-12-01 10:00:00",
            "test_agri_AP",
            evidence=ev_agri,
        ),
        _quote_row(
            "AP",
            "2024-01-06",
            8550,
            "CNY/t",
            "2024-01-06 10:00:00",
            "test_agri_AP",
            evidence=ev_agri,
        ),
        _quote_row(
            "ao",
            "2024-01-02",
            3300,
            "CNY/t",
            "2024-01-02 10:00:00",
            "test_agri_ao_wrong_folder",
            evidence=ev_metals,
        ),
        _quote_row(
            "b", "2024-01-02", 3700, "CNY/t", "2024-01-02 10:00:00", "test_b_unapproved",
            evidence=ev_agri
        ),
        _quote_row(
            "AP", "2024-01-05", 8540, "CNY/t", "2024-01-05 10:00:00", "",
            evidence=ev_agri
        ),
    ]
    _write_quotes(spot8_root / "agri" / "quotes.csv", agri_rows)
    # Must never be read by the build (no reference series ingestion).
    _write_quotes(
        spot8_root / "agri" / "references.csv",
        [
            _quote_row(
                "AP",
                "2024-01-02",
                1,
                "CNY/t",
                "2024-01-02 09:00:00",
                "reference_only_source",
                evidence="data/raw/rolling/spot8/agri/cache/missing_ref.html",
            )
        ],
    )
    _write_quotes(
        spot8_root / "metals" / "quotes.csv",
        [
            _quote_row(
                "ao",
                "2024-01-02",
                3300,
                "CNY/t",
                "2024-01-02 10:00:00",
                "test_metals_ao",
                evidence=ev_metals,
                grade="冶金级氧化铝",
                location="山西",
                tax="含税",
            ),
            _quote_row(
                "ao",
                "2024-01-03",
                3310,
                "CNY/t",
                "2024-01-03 10:00:00",
                "test_metals_ao",
                evidence=ev_metals,
            ),
            _quote_row(
                "ao",
                "2024-01-04",
                3320,
                "CNY/t",
                "2024-01-04 10:00:00",
                "test_metals_ao",
                evidence=ev_metals,
            ),
        ],
    )
    _write_quotes(
        spot8_root / "bonded" / "quotes.csv",
        [
            _quote_row(
                "sc",
                "2024-01-02",
                570.5,
                "CNY/bbl",
                "2024-01-02 17:59:59",
                "test_bonded_sc",
                evidence=ev_bonded,
                grade="中质含硫原油",
                location="舟山保税",
                tax="保税不含税",
            ),
            _quote_row(
                "sc",
                "2024-01-03",
                571.0,
                "CNY/bbl",
                "2024-01-03 10:00:00",
                "test_bonded_sc",
                evidence=ev_bonded,
            ),
            _quote_row(
                "sc",
                "2024-01-04",
                572.0,
                "CNY/t",
                "2024-01-04 10:00:00",
                "test_bonded_sc",
                evidence=ev_bonded,
            ),
        ],
    )
    return {
        "project_root": tmp_path,
        "spot8_root": spot8_root,
        "real_returns": real_returns_path,
        "agri_rows": len(agri_rows),
        "metals_rows": 3,
        "bonded_rows": 3,
    }


def test_build_spot8_basis_filters_rows_and_mirrors_project_basis(tmp_path) -> None:
    env = _make_build_env(tmp_path)
    real_returns_before = env["real_returns"].read_bytes()

    summary = spot8.build_spot8_basis(
        "agri:AP,metals:ao,bonded:sc",
        project_root=env["project_root"],
    )

    verified = env["spot8_root"] / "verified"
    parquet_path = verified / "project_basis.parquet"
    audit_path = verified / "audit.json"
    accepted_path = verified / "accepted_rows.csv"
    rejected_path = verified / "rejected_rows.csv"
    assert summary["verified_ok"] is True
    assert summary["rows"] == 4
    assert summary["rows_accepted"] == 4
    assert summary["rows_rejected"] == 20
    assert summary["unique_symbols"] == 3
    assert summary["min_trade_date"] == "2024-01-02"
    assert summary["max_trade_date"] == "2024-01-03"
    assert all(path.is_file() for path in (parquet_path, audit_path, accepted_path, rejected_path))
    assert env["real_returns"].read_bytes() == real_returns_before
    assert not (env["project_root"] / "data" / "processed" / "rolling" / "alt").exists()

    project = pd.read_parquet(parquet_path)
    assert list(project.columns) == list(SPOT_BASIS_SCHEMA)
    assert str(project["symbol"].dtype) == "string"
    assert len(project) == 4
    project = project.set_index(["trade_date", "symbol"])
    assert list(project.index) == sorted(project.index)

    ap = project.loc[(pd.Timestamp("2024-01-02"), "AP")]
    assert ap["raw_symbol"] == "苹果"
    assert ap["spot_price"] == pytest.approx(8500.0)
    assert ap["dom_contract"] == "CZCE.AP405"
    assert ap["dom_price"] == pytest.approx(8480.0)
    assert ap["dom_basis"] == pytest.approx(-20.0)
    assert ap["dom_basis_rate"] == pytest.approx(8480.0 / 8500.0 - 1.0)
    assert ap["available_at"] == pd.Timestamp("2024-01-02 18:00:00")
    assert ap["source"] == "spot8_AP_test_agri_AP"
    assert pd.isna(ap["near_contract"])
    assert math.isnan(ap["near_price"])
    assert math.isnan(ap["near_basis"])
    assert math.isnan(ap["near_basis_rate"])

    ao = project.loc[(pd.Timestamp("2024-01-02"), "ao")]
    assert ao["raw_symbol"] == "氧化铝"
    assert ao["source"] == "spot8_ao_test_metals_ao"
    assert ao["dom_contract"] == "SHFE.ao2405"
    assert ao["dom_basis"] == pytest.approx(-50.0)

    sc = project.loc[(pd.Timestamp("2024-01-02"), "sc")]
    assert sc["raw_symbol"] == "原油"
    assert sc["spot_price"] == pytest.approx(570.5)
    assert sc["dom_price"] == pytest.approx(565.0)
    assert sc["source"] == "spot8_sc_test_bonded_sc"
    assert sc["available_at"] == pd.Timestamp("2024-01-02 18:00:00")
    assert (pd.Timestamp("2024-01-03"), "AP") in project.index

    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    assert audit["verified_ok"] is True
    assert audit["input_rows"] == 24
    assert audit["rows"] == 4
    assert audit["rows_accepted"] == 4
    assert audit["rows_rejected"] == 20
    assert audit["rows_accepted"] + audit["rows_rejected"] == audit["input_rows"]
    assert audit["target_window"] == ["2024-01-02", "2024-01-08"]
    assert audit["paths"]["project_basis"] == (
        "data/raw/rolling/spot8/verified/project_basis.parquet"
    )
    assert set(audit["per_symbol"]) == {"AP", "ao", "sc"}
    assert audit["per_symbol"]["AP"]["accepted_rows"] == 2
    assert audit["per_symbol"]["AP"]["folder"] == "agri"
    assert audit["per_symbol"]["ao"]["accepted_rows"] == 1
    assert audit["per_symbol"]["sc"]["accepted_rows"] == 1
    assert audit["per_symbol"]["sc"]["declared"]["sources"] == ["test_bonded_sc"]
    assert audit["rejected_by_reason"] == {
        "before_listing_date": 1,
        "duplicate_symbol_trade_date": 2,
        "invalid_evidence_path": 2,
        "invalid_local_close": 1,
        "invalid_local_contract": 1,
        "invalid_published_at": 1,
        "invalid_spot_price": 1,
        "missing_evidence": 1,
        "missing_published_at": 1,
        "missing_source": 1,
        "no_local_close": 1,
        "non_trading_day": 1,
        "publish_after_1800": 1,
        "publish_date_not_same_day": 1,
        "symbol_not_approved_for_folder": 1,
        "unapproved_symbol": 1,
        "wrong_unit": 2,
    }

    accepted = pd.read_csv(accepted_path, dtype=str, keep_default_na=False)
    rejected = pd.read_csv(rejected_path, dtype=str, keep_default_na=False)
    assert len(accepted) == 4
    assert len(rejected) == 20
    assert set(accepted["final_source"]) == {
        "spot8_AP_test_agri_AP",
        "spot8_ao_test_metals_ao",
        "spot8_sc_test_bonded_sc",
    }
    assert "reference_only_source" not in set(accepted["source"])
    assert "reference_only_source" not in set(rejected["source"])
    assert set(rejected["reason"]) == set(audit["rejected_by_reason"])
    assert Counter(rejected["reason"]) == Counter(audit["rejected_by_reason"])
    assert "references.csv" not in accepted.to_csv(index=False)
    assert "references.csv" not in rejected.to_csv(index=False)


def test_build_spot8_basis_cli_and_all_rejected_writes_empty_schema(tmp_path, capsys) -> None:
    env = _make_build_env(tmp_path)
    code = spot8.main(
        [
            "--approve",
            "agri:AP,metals:ao,bonded:sc",
            "--project-root",
            str(env["project_root"]),
        ]
    )
    captured = capsys.readouterr()
    assert code == 0
    payload = json.loads(captured.out)
    assert payload["rows"] == 4
    assert payload["rows_rejected"] == 20

    _write_quotes(
        env["spot8_root"] / "agri" / "quotes.csv",
        [
            _quote_row(
                "AP",
                "2024-01-05",
                8540,
                "CNY/t",
                "",
                "test_agri_AP",
                evidence="data/raw/rolling/spot8/agri/cache/ev_agri.html",
            )
        ],
    )
    summary = spot8.build_spot8_basis(
        "agri:AP",
        project_root=env["project_root"],
    )
    assert summary["rows"] == 0
    assert summary["rows_rejected"] == 1
    empty = pd.read_parquet(env["spot8_root"] / "verified" / "project_basis.parquet")
    assert empty.empty
    assert list(empty.columns) == list(SPOT_BASIS_SCHEMA)
    empty_audit = json.loads(
        (env["spot8_root"] / "verified" / "audit.json").read_text(encoding="utf-8")
    )
    assert empty_audit["rows"] == 0
    assert empty_audit["rows_accepted"] == 0
    assert empty_audit["rows_rejected"] == 1
    assert empty_audit["min_trade_date"] is None


def test_parse_approvals_rejects_invalid_or_duplicate_entries() -> None:
    assert spot8.parse_approvals("agri:AP,agri:CJ,metals:ao") == {
        "AP": "agri",
        "CJ": "agri",
        "ao": "metals",
    }
    with pytest.raises(ValueError, match="not approved-eligible"):
        spot8.parse_approvals("agri:cs")
    with pytest.raises(ValueError, match="duplicate approval"):
        spot8.parse_approvals("agri:AP,metals:AP")
    with pytest.raises(ValueError, match="invalid approved subfolder"):
        spot8.parse_approvals("../agri:AP")
    with pytest.raises(ValueError, match="FOLDER:SYMBOL"):
        spot8.parse_approvals("agriAP")


def test_build_spot8_basis_requires_plan_columns(tmp_path) -> None:
    env = _make_build_env(tmp_path)
    frame = pd.read_csv(env["spot8_root"] / "agri" / "quotes.csv", dtype=str)
    frame = frame.drop(columns=["tax"])
    frame.to_csv(env["spot8_root"] / "agri" / "quotes.csv", index=False)
    with pytest.raises(ValueError, match="missing required columns"):
        spot8.build_spot8_basis("agri:AP", project_root=env["project_root"])


def _basis_row(
    day: pd.Timestamp,
    symbol: str,
    *,
    spot_price: float,
    dom_contract: str | None,
    dom_price: float | None,
    source: str,
    raw_symbol: str,
) -> dict:
    if dom_contract is None or dom_price is None:
        dom_basis = math.nan
        dom_basis_rate = math.nan
    else:
        dom_basis = dom_price - spot_price
        dom_basis_rate = dom_price / spot_price - 1.0
    return {
        "trade_date": pd.Timestamp(day),
        "symbol": symbol,
        "raw_symbol": raw_symbol,
        "spot_price": spot_price,
        "near_contract": None,
        "near_price": math.nan,
        "dom_contract": dom_contract,
        "dom_price": dom_price,
        "near_basis": math.nan,
        "dom_basis": dom_basis,
        "near_basis_rate": math.nan,
        "dom_basis_rate": dom_basis_rate,
        "available_at": pd.Timestamp(day) + EIGHTEEN,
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


def _make_publish_env(tmp_path: Path, *, primary_ap_spot: float = 8500.0) -> dict:
    root = tmp_path / "data" / "processed" / "rolling"
    raw_root = tmp_path / "data" / "raw" / "rolling"
    reports = tmp_path / "reports"
    truth = _truth_frame(
        [
            _truth_row("2024-01-02", "rb", "SHFE.rb2405", 3470.0),
            _truth_row("2024-01-03", "rb", "SHFE.rb2405", 3480.0),
            _truth_row("2024-01-02", "cs", "DCE.cs2405", 2300.0),
            _truth_row("2024-01-03", "cs", "DCE.cs2405", 2310.0),
            _truth_row("2024-01-02", "AP", "CZCE.AP405", 8480.0),
            _truth_row("2024-01-03", "AP", "CZCE.AP405", 8490.0),
            _truth_row("2024-01-02", "ao", "SHFE.ao2405", 3250.0),
            _truth_row("2024-01-03", "ao", "SHFE.ao2405", 3260.0),
        ]
    )
    _write_parquet(truth, root / "real_returns.parquet")

    primary_rows = [
        _basis_row(
            DATES[0],
            "rb",
            spot_price=3490.0,
            dom_contract="SHFE.rb2405",
            dom_price=3470.0,
            source=B_SOURCE,
            raw_symbol="螺纹钢",
        ),
        _basis_row(
            DATES[0],
            "AP",
            spot_price=primary_ap_spot,
            dom_contract="CZCE.AP405",
            dom_price=8480.0,
            source=B_SOURCE,
            raw_symbol="旧苹果",
        ),
    ]
    _write_parquet(
        _basis_frame(primary_rows),
        raw_root / "basis_built" / "project_basis.parquet",
    )
    _write_parquet(
        _basis_frame(
            [
                _basis_row(
                    DATES[0],
                    "cs",
                    spot_price=2400.0,
                    dom_contract="DCE.cs2405",
                    dom_price=2300.0,
                    source=CS_SOURCE,
                    raw_symbol="玉米淀粉",
                )
            ]
        ),
        raw_root / "extra_spot" / "project_basis.parquet",
    )

    ev_agri = _write_evidence(tmp_path, "data/raw/rolling/spot8/agri/cache/ev.html")
    ev_metals = _write_evidence(tmp_path, "data/raw/rolling/spot8/metals/cache/ev.html")
    _write_quotes(
        tmp_path / "data" / "raw" / "rolling" / "spot8" / "agri" / "quotes.csv",
        [
            _quote_row(
                "AP",
                "2024-01-02",
                8500,
                "CNY/t",
                "2024-01-02 09:30:00",
                "test_agri_AP",
                evidence=ev_agri,
            )
        ],
    )
    _write_quotes(
        tmp_path / "data" / "raw" / "rolling" / "spot8" / "metals" / "quotes.csv",
        [
            _quote_row(
                "ao",
                "2024-01-02",
                3300,
                "CNY/t",
                "2024-01-02 10:00:00",
                "test_metals_ao",
                evidence=ev_metals,
            )
        ],
    )
    return {
        "root": root,
        "raw_root": raw_root,
        "reports": reports,
        "project_root": tmp_path,
        "spot8_parquet": raw_root / "spot8" / "verified" / "project_basis.parquet",
    }


def _build_integration_spot8(env: dict) -> None:
    spot8.build_spot8_basis(
        "agri:AP,metals:ao",
        project_root=env["project_root"],
    )


def test_publish_integrates_spot8_preserving_primary_and_cs(tmp_path) -> None:
    env = _make_publish_env(tmp_path)
    _build_integration_spot8(env)
    spot8_before = env["spot8_parquet"].read_bytes()
    logs: list[str] = []

    summary = publication.publish(
        env["root"],
        env["raw_root"],
        env["reports"],
        basis=True,
        receipts=False,
        log=logs.append,
    )

    assert summary["published"] is True
    planned = {item["table"]: item for item in summary["planned"]}
    assert planned["project_basis"]["rows"] == 4
    assert env["spot8_parquet"].read_bytes() == spot8_before
    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet").set_index(
        ["trade_date", "symbol"]
    )
    assert len(project) == 4
    assert project.loc[(DATES[0], "rb"), "source"] == B_SOURCE
    assert project.loc[(DATES[0], "cs"), "source"] == CS_SOURCE
    # Primary B row must win over the identical spot8 approval for AP.
    assert project.loc[(DATES[0], "AP"), "source"] == B_SOURCE
    assert project.loc[(DATES[0], "AP"), "raw_symbol"] == "旧苹果"
    assert project.loc[(DATES[0], "ao"), "source"] == "spot8_ao_test_metals_ao"
    assert project.loc[(DATES[0], "ao"), "raw_symbol"] == "氧化铝"
    assert project.loc[(DATES[0], "ao"), "dom_contract"] == "SHFE.ao2405"
    assert project.loc[(DATES[0], "ao"), "dom_basis"] == pytest.approx(-50.0)

    report = json.loads(
        (env["reports"] / publication.COVERAGE_JSON_NAME).read_text(encoding="utf-8")
    )
    project_report = report["series"]["project_basis"]
    assert project_report["rows"] == 4
    assert set(project_report["by_source"]) == {
        B_SOURCE,
        CS_SOURCE,
        "spot8_ao_test_metals_ao",
    }
    assert project_report["by_symbol"]["AP"]["sources"] == [B_SOURCE]
    assert project_report["by_symbol"]["ao"]["sources"] == ["spot8_ao_test_metals_ao"]
    assert any("DRY RUN" not in line for line in logs)


def test_publish_rejects_conflicting_spot8_overlap_without_writing(tmp_path) -> None:
    env = _make_publish_env(tmp_path, primary_ap_spot=8505.0)
    _build_integration_spot8(env)
    alt_path = env["root"] / "alt" / "project_basis.parquet"

    with pytest.raises(ValueError, match="conflicting extra observation"):
        publication.publish(
            env["root"],
            env["raw_root"],
            env["reports"],
            basis=True,
            receipts=False,
            dry_run=True,
        )

    assert not alt_path.exists()
    assert not env["reports"].exists()


@pytest.mark.parametrize(
    ("mutator", "match"),
    [
        (
            lambda frame: frame.__setitem__(
                "available_at",
                frame["trade_date"] + EIGHTEEN + pd.Timedelta(seconds=1),
            ),
            "available_at exceeds",
        ),
        (
            lambda frame: frame.__setitem__(
                "dom_contract",
                frame["dom_contract"].where(frame["symbol"].ne("ao"), "SHFE.ao2505"),
            ),
            "does not match real_returns",
        ),
    ],
)
def test_publish_validates_spot8_candidate_like_existing_project_inputs(
    tmp_path, mutator, match: str
) -> None:
    env = _make_publish_env(tmp_path, primary_ap_spot=1.0)
    _build_integration_spot8(env)
    frame = pd.read_parquet(env["spot8_parquet"])
    mutator(frame)
    frame.to_parquet(env["spot8_parquet"], index=False)

    with pytest.raises(ValueError, match=match):
        publication.publish(
            env["root"],
            env["raw_root"],
            env["reports"],
            basis=True,
            receipts=False,
            dry_run=True,
        )
    assert not (env["root"] / "alt" / "project_basis.parquet").exists()
    assert not env["reports"].exists()


def test_publish_without_spot8_keeps_old_behavior(tmp_path) -> None:
    env = _make_publish_env(tmp_path)
    logs: list[str] = []

    summary = publication.publish(
        env["root"],
        env["raw_root"],
        env["reports"],
        basis=True,
        receipts=False,
        log=logs.append,
    )

    assert summary["published"] is True
    project = pd.read_parquet(env["root"] / "alt" / "project_basis.parquet")
    assert len(project) == 3
    assert not any("project_basis.spot8" in line for line in summary["skipped"])
    assert not any("project_basis.spot8" in line for line in logs)
