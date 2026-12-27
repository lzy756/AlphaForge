"""Offline tests for spot8 continuity audit and incremental combine tooling."""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import build_spot8_basis as basis  # noqa: E402
import spot8_continuity as sc  # noqa: E402

DAYS = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-08"]


def _truth_frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    frame["trade_date"] = pd.to_datetime(frame["trade_date"]).astype("datetime64[ns]")
    frame["symbol"] = frame["symbol"].astype("string")
    frame["dominant_contract"] = frame["dominant_contract"].astype("string")
    frame["close_raw"] = pd.to_numeric(frame["close_raw"], errors="coerce").astype("float64")
    return frame


def _write_truth(project_root: Path, rows: list[dict]) -> Path:
    path = project_root / "data" / "processed" / "rolling" / "real_returns.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    _truth_frame(rows).to_parquet(path, index=False)
    return path


def _write_basis(project_root: Path, rows: list[dict]) -> Path:
    path = project_root / "data" / "processed" / "rolling" / "alt" / "project_basis.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(
        rows,
        columns=["trade_date", "symbol", "spot_price", "dom_price", "dom_basis_rate"],
    )
    frame["trade_date"] = pd.to_datetime(frame["trade_date"]).astype("datetime64[ns]")
    frame["symbol"] = frame["symbol"].astype("string")
    for column in ("spot_price", "dom_price", "dom_basis_rate"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    frame.to_parquet(path, index=False)
    return path


def _basis_row(
    day: str,
    symbol: str,
    *,
    price: float = 8000.0,
    rate: float = 0.01,
) -> dict:
    return {
        "trade_date": day,
        "symbol": symbol,
        "spot_price": price,
        "dom_price": price * (1 + rate),
        "dom_basis_rate": rate,
    }


def _make_audit_env(project_root: Path) -> None:
    truth = [
        # AP: all five sessions valid; invalid calendar case lives on CJ/PK/lu.
        *[
            {
                "trade_date": day,
                "symbol": "AP",
                "dominant_contract": "CZCE.AP405",
                "close_raw": 8000.0,
            }
            for day in DAYS
        ],
        # CJ: 2024-01-04 zero close and 2024-01-05 empty contract are excluded.
        {"trade_date": "2024-01-02", "symbol": "CJ", "dominant_contract": "CZCE.CJ405", "close_raw": 10000.0},
        {"trade_date": "2024-01-03", "symbol": "CJ", "dominant_contract": "CZCE.CJ405", "close_raw": 10010.0},
        {"trade_date": "2024-01-04", "symbol": "CJ", "dominant_contract": "CZCE.CJ405", "close_raw": 0.0},
        {"trade_date": "2024-01-05", "symbol": "CJ", "dominant_contract": pd.NA, "close_raw": 10020.0},
        {"trade_date": "2024-01-08", "symbol": "CJ", "dominant_contract": "CZCE.CJ405", "close_raw": 10030.0},
        # PK: no valid sessions at all (negative close / empty contract).
        {"trade_date": "2024-01-02", "symbol": "PK", "dominant_contract": "CZCE.PK405", "close_raw": -1.0},
        {"trade_date": "2024-01-03", "symbol": "PK", "dominant_contract": "", "close_raw": 9000.0},
        # ao: fully covered.
        *[
            {
                "trade_date": day,
                "symbol": "ao",
                "dominant_contract": "SHFE.ao2405",
                "close_raw": 3200.0,
            }
            for day in DAYS
        ],
        # b: no observations in basis.
        *[
            {
                "trade_date": day,
                "symbol": "b",
                "dominant_contract": "DCE.b2405",
                "close_raw": 3500.0,
            }
            for day in DAYS
        ],
        # nr: first three sessions covered.
        *[
            {
                "trade_date": day,
                "symbol": "nr",
                "dominant_contract": "INE.nr2405",
                "close_raw": 12000.0,
            }
            for day in DAYS
        ],
        # lu: invalid close only.
        {"trade_date": "2024-01-02", "symbol": "lu", "dominant_contract": "SHFE.lu2405", "close_raw": 0.0},
    ]
    _write_truth(project_root, truth)
    basis_rows = [
        # AP observed 01-02 and 01-03 only.
        _basis_row("2024-01-02", "AP"),
        _basis_row("2024-01-03", "AP"),
        # NaN rate row must not count as observed even if the row exists.
        _basis_row("2024-01-04", "AP", rate=float("nan")),
        # CJ valid sessions are 02, 03, 08; observe 02 and 08.
        _basis_row("2024-01-02", "CJ", price=10000.0),
        _basis_row("2024-01-03", "CJ", price=10000.0, rate=float("nan")),
        _basis_row("2024-01-08", "CJ", price=10000.0),
        # ao fully covered.
        *[_basis_row(day, "ao", price=3200.0) for day in DAYS],
        # nr covered 02, 03, 04.
        *[_basis_row(day, "nr", price=12000.0) for day in DAYS[:3]],
        # Unknown symbol rows are ignored.
        _basis_row("2024-01-02", "XX", price=1.0),
    ]
    _write_basis(project_root, basis_rows)


def test_audit_continuity_summary_gaps_and_empty_symbols(tmp_path: Path) -> None:
    _make_audit_env(tmp_path)
    result = sc.audit_continuity(start="2024-01-01", project_root=tmp_path)
    summary = {row["symbol"]: row for row in result["summary"]}

    assert list(summary) == list(sc.ALL_SYMBOLS)
    assert len(result["summary"]) == 8

    ap = summary["AP"]
    assert (ap["expected"], ap["observed"], ap["missing"]) == (5, 2, 3)
    assert ap["coverage_pct"] == 40.0
    assert (ap["first_seen"], ap["last_seen"]) == ("2024-01-02", "2024-01-03")
    assert (ap["longest_missing_run"], ap["longest_covered"], ap["trailing_missing"]) == (3, 2, 3)

    cj = summary["CJ"]
    assert (cj["expected"], cj["observed"], cj["missing"]) == (3, 2, 1)
    assert cj["coverage_pct"] == pytest.approx(66.6667, abs=1e-4)
    assert (cj["first_seen"], cj["last_seen"]) == ("2024-01-02", "2024-01-08")
    assert (cj["longest_missing_run"], cj["longest_covered"], cj["trailing_missing"]) == (1, 1, 0)

    pk = summary["PK"]
    assert (pk["expected"], pk["observed"], pk["missing"], pk["coverage_pct"]) == (0, 0, 0, 0.0)
    assert (pk["first_seen"], pk["last_seen"]) == ("", "")
    assert (pk["longest_missing_run"], pk["longest_covered"], pk["trailing_missing"]) == (0, 0, 0)

    ao = summary["ao"]
    assert (ao["coverage_pct"], ao["longest_covered"], ao["trailing_missing"]) == (100.0, 5, 0)
    assert (ao["first_seen"], ao["last_seen"]) == ("2024-01-02", "2024-01-08")

    b = summary["b"]
    assert (b["observed"], b["missing"], b["coverage_pct"]) == (0, 5, 0.0)
    assert (b["longest_missing_run"], b["longest_covered"], b["trailing_missing"]) == (5, 0, 5)

    nr = summary["nr"]
    assert (nr["coverage_pct"], nr["longest_missing_run"], nr["trailing_missing"]) == (60.0, 2, 2)

    assert summary["lu"]["expected"] == 0
    assert summary["sc"]["expected"] == 0

    gaps = result["gaps"]
    missing_counts = [row["missing_sessions"] for row in gaps]
    assert missing_counts == sorted(missing_counts, reverse=True)
    assert gaps[0]["symbol"] == "b" and gaps[0]["missing_sessions"] == 5
    ap_gaps = [row for row in gaps if row["symbol"] == "AP"]
    assert ap_gaps == [
        {
            "symbol": "AP",
            "start_date": "2024-01-04",
            "end_date": "2024-01-08",
            "missing_sessions": 3,
            "expected_sessions": 5,
            "coverage_pct": 40.0,
        }
    ]
    cj_gaps = [row for row in gaps if row["symbol"] == "CJ"]
    assert [(row["start_date"], row["end_date"], row["missing_sessions"]) for row in cj_gaps] == [
        ("2024-01-03", "2024-01-03", 1)
    ]
    nr_gaps = [row for row in gaps if row["symbol"] == "nr"]
    assert [(row["start_date"], row["end_date"], row["missing_sessions"]) for row in nr_gaps] == [
        ("2024-01-05", "2024-01-08", 2),
    ]

    summary_csv = pd.read_csv(tmp_path / "reports" / "spot8_continuity" / "summary.csv")
    gaps_csv = pd.read_csv(tmp_path / "reports" / "spot8_continuity" / "gaps.csv")
    assert list(summary_csv.columns) == list(sc.SUMMARY_COLUMNS)
    assert list(gaps_csv.columns) == list(sc.GAP_COLUMNS)
    assert len(summary_csv) == 8
    assert len(gaps_csv) == len(gaps)
    assert "NaN" not in summary_csv.to_csv(index=False)


def test_audit_cli_and_empty_basis_are_safe(tmp_path: Path) -> None:
    empty_truth = _truth_frame(
        [
            {
                "trade_date": day,
                "symbol": "AP",
                "dominant_contract": "CZCE.AP405",
                "close_raw": 8000.0,
            }
            for day in DAYS[:2]
        ]
    )
    truth_path = tmp_path / "data" / "processed" / "rolling" / "real_returns.parquet"
    truth_path.parent.mkdir(parents=True, exist_ok=True)
    empty_truth.to_parquet(truth_path, index=False)
    basis_path = tmp_path / "empty_basis.parquet"
    pd.DataFrame(
        {
            "trade_date": pd.to_datetime([]).astype("datetime64[ns]"),
            "symbol": pd.Series([], dtype="string"),
            "spot_price": pd.Series([], dtype="float64"),
            "dom_basis_rate": pd.Series([], dtype="float64"),
        }
    ).to_parquet(basis_path, index=False)

    rc = sc.main(
        [
            "audit",
            "--start",
            "2024-01-02",
            "--end",
            "2024-01-03",
            "--basis",
            str(basis_path),
            "--project-root",
            str(tmp_path),
        ]
    )
    assert rc == 0
    out_dir = tmp_path / "reports" / "spot8_continuity"
    summary = pd.read_csv(out_dir / "summary.csv").fillna("")
    gaps = pd.read_csv(out_dir / "gaps.csv")
    assert len(summary) == 8
    assert list(gaps.columns) == list(sc.GAP_COLUMNS)
    # AP has two expected sessions and an empty basis => one all-missing run.
    assert len(gaps) == 1
    assert gaps.iloc[0]["symbol"] == "AP"
    assert gaps.iloc[0]["missing_sessions"] == 2
    assert gaps.iloc[0]["start_date"] == "2024-01-02"
    assert gaps.iloc[0]["end_date"] == "2024-01-03"
    ap = summary[summary["symbol"] == "AP"].iloc[0]
    assert ap["expected"] == 2
    assert ap["observed"] == 0
    assert ap["coverage_pct"] == 0.0
    assert ap["first_seen"] == ""
    assert ap["last_seen"] == ""
    assert ap["longest_missing_run"] == 2
    assert ap["trailing_missing"] == 2
    for symbol in sc.ALL_SYMBOLS[1:]:
        row = summary[summary["symbol"] == symbol].iloc[0]
        assert row["expected"] == 0
        assert row["coverage_pct"] == 0.0
    payload = json.loads((out_dir / "audit.json").read_text(encoding="utf-8"))
    assert payload["gap_rows"] == 1


def _quote(**overrides: object) -> dict[str, str]:
    row = {
        "symbol": "AP",
        "trade_date": "2024-01-02",
        "spot_price": "8500.0",
        "unit": "CNY/t",
        "published_at": "2024-01-02 09:00:00",
        "source": "test_source",
        "url": "https://example.test/quote",
        "grade": "grade",
        "location": "location",
        "tax": "tax",
        "evidence": "data/raw/rolling/spot8/agri/cache/ap.html",
    }
    row.update({key: str(value) for key, value in overrides.items()})
    return row


def _write_quote_csv(path: Path, rows: list[dict], columns: tuple[str, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=list(columns),
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def _make_combine_env(project_root: Path) -> Path:
    spot8 = project_root / "data" / "raw" / "rolling" / "spot8"
    evidence_files = {
        "data/raw/rolling/spot8/agri/cache/ap.html",
        "data/raw/rolling/spot8/metals/cache/b.html",
        "data/raw/rolling/spot8/daily/cache/cj.html",
        "data/raw/rolling/spot8/screened/cache/cj.html",
        "data/raw/rolling/spot8/farms/cache/nr.html",
        "data/raw/rolling/spot8/agri/cache/lu.html",
    }
    for relative in evidence_files:
        path = project_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("<html>cached evidence</html>", encoding="utf-8")

    accepted_rows = [
        _quote(
            symbol="AP",
            trade_date="2024-01-02",
            spot_price="8500.0",
            source="old_agri_source",
            url="https://old.test/ap-0102",
            evidence="data/raw/rolling/spot8/agri/cache/ap.html",
            folder="agri",
        ),
        _quote(
            symbol="AP",
            trade_date="2024-01-03",
            spot_price="8510.0",
            published_at="2024-01-03 09:00:00",
            source="old_agri_source",
            url="https://old.test/ap-0103",
            evidence="data/raw/rolling/spot8/agri/cache/ap.html",
            folder="agri",
        ),
        _quote(
            symbol="b",
            trade_date="2024-01-02",
            spot_price="3200.0",
            source="old_metals_source",
            url="https://old.test/b-0102",
            evidence="data/raw/rolling/spot8/metals/cache/b.html",
            folder="metals",
        ),
        _quote(
            symbol="CJ",
            trade_date="2024-01-04",
            spot_price="10000.0",
            published_at="2024-01-04 09:00:00",
            source="old_screened_source",
            url="https://old.test/cj-0104",
            evidence="data/raw/rolling/spot8/screened/cache/cj.html",
            folder="screened",
        ),
        _quote(
            symbol="nr",
            trade_date="2024-01-05",
            spot_price="12000.0",
            unit="CNY/t",
            published_at="2024-01-05 09:00:00",
            source="old_farms_source",
            url="https://old.test/nr-0105",
            evidence="data/raw/rolling/spot8/farms/cache/nr.html",
            folder="farms",
        ),
        # Historical lu must not enter combined output.
        _quote(
            symbol="lu",
            trade_date="2024-01-02",
            spot_price="4000.0",
            source="old_lu_source",
            url="https://old.test/lu",
            evidence="data/raw/rolling/spot8/agri/cache/lu.html",
            folder="agri",
        ),
    ]
    _write_quote_csv(
        spot8 / "verified" / "accepted_rows.csv",
        accepted_rows,
        sc.QUOTE_COLUMNS + ("folder", "row_number"),
    )

    agri_rows = [
        # Conflict with old AP row: old must win and both URLs are logged.
        _quote(
            symbol="AP",
            trade_date="2024-01-02",
            spot_price="9999.0",
            published_at="2024-01-02 10:00:00",
            source="new_agri_source",
            url="https://new.test/ap-conflict",
        ),
        # Genuinely new day.
        _quote(
            symbol="AP",
            trade_date="2024-01-04",
            spot_price="8520.0",
            published_at="2024-01-04 09:00:00",
            source="new_agri_source",
            url="https://new.test/ap-new",
        ),
        # Exact duplicate from the same file: logged, not kept twice.
        _quote(
            symbol="AP",
            trade_date="2024-01-04",
            spot_price="8520",
            published_at="2024-01-04 09:00:00",
            source="new_agri_source",
            url="https://new.test/ap-new",
        ),
        # Unparseable rows.
        _quote(symbol="AP", trade_date="2024-01-05", spot_price="abc"),
        _quote(
            symbol="AP",
            trade_date="2024-01-05",
            published_at="2024-01-05 09:00:00",
            evidence="../outside.html",
        ),
        _quote(symbol="AP", trade_date="2024-13-99"),
        _quote(
            symbol="AP",
            trade_date="2024-01-05",
            published_at="2024-01-05 09:00:00",
            evidence="data/raw/rolling/spot8/agri/references.csv",
        ),
        # Symbols not approved for this folder / not allowed at all.
        _quote(
            symbol="CJ",
            trade_date="2024-01-05",
            unit="CNY/t",
            published_at="2024-01-05 09:00:00",
            source="new_agri_source",
            url="https://new.test/cj-wrong-folder",
            evidence="data/raw/rolling/spot8/daily/cache/cj.html",
        ),
        _quote(
            symbol="lu",
            trade_date="2024-01-02",
            spot_price="4000.0",
            source="new_agri_source",
            url="https://new.test/lu",
            evidence="data/raw/rolling/spot8/agri/cache/lu.html",
        ),
    ]
    agri_path = spot8 / "agri" / "quotes.csv"
    _write_quote_csv(agri_path, agri_rows, sc.QUOTE_COLUMNS)
    # Append a malformed row (missing the evidence column).
    with agri_path.open("a", encoding="utf-8", newline="") as handle:
        handle.write(
            "AP,2024-01-08,8600,CNY/t,2024-01-08 09:00:00,new_agri_source,"
            "https://new.test/ap-malformed,grade,location,tax\n"
        )

    daily_rows = [
        # Conflict with old screened CJ row.
        _quote(
            symbol="CJ",
            trade_date="2024-01-04",
            spot_price="10100.0",
            published_at="2024-01-04 09:00:00",
            source="new_daily_source",
            url="https://new.test/cj-conflict-old",
            evidence="data/raw/rolling/spot8/daily/cache/cj.html",
        ),
        # New row, then a conflicting duplicate from the same new source.
        _quote(
            symbol="CJ",
            trade_date="2024-01-08",
            spot_price="10200.0",
            published_at="2024-01-08 09:00:00",
            source="new_daily_source",
            url="https://new.test/cj-new",
            evidence="data/raw/rolling/spot8/daily/cache/cj.html",
        ),
        _quote(
            symbol="CJ",
            trade_date="2024-01-08",
            spot_price="10900.0",
            published_at="2024-01-08 09:00:00",
            source="new_daily_source",
            url="https://new.test/cj-new-conflict",
            evidence="data/raw/rolling/spot8/daily/cache/cj.html",
        ),
    ]
    _write_quote_csv(spot8 / "daily" / "quotes.csv", daily_rows, sc.QUOTE_COLUMNS)

    # references.csv must never be read, even when a folder is approved.
    _write_quote_csv(
        spot8 / "daily" / "references.csv",
        [
            _quote(
                symbol="CJ",
                trade_date="2024-01-09",
                spot_price="12345.0",
                published_at="2024-01-09 09:00:00",
                source="reference_source",
                url="https://new.test/reference",
                evidence="data/raw/rolling/spot8/daily/cache/cj.html",
            )
        ],
        sc.QUOTE_COLUMNS,
    )
    # Unapproved folder must not be read.
    _write_quote_csv(
        spot8 / "ports" / "quotes.csv",
        [
            _quote(
                symbol="b",
                trade_date="2024-01-03",
                spot_price="3300.0",
                published_at="2024-01-03 09:00:00",
                source="new_ports_source",
                url="https://new.test/b-ports",
                evidence="data/raw/rolling/spot8/metals/cache/b.html",
            )
        ],
        sc.QUOTE_COLUMNS,
    )
    return spot8


def test_combine_quotes_dedup_conflicts_provenance_and_rejects(tmp_path: Path) -> None:
    spot8 = _make_combine_env(tmp_path)
    result = sc.combine_quotes(
        add="agri:AP,daily:CJ",
        project_root=tmp_path,
    )
    combined = spot8 / "combined"
    quotes = pd.read_csv(combined / "quotes.csv", dtype=str, keep_default_na=False)
    assert list(quotes.columns) == list(sc.QUOTE_COLUMNS)
    keys = list(zip(quotes["symbol"], quotes["trade_date"], strict=True))
    assert len(keys) == len(set(keys))
    by_key = {(row["symbol"], row["trade_date"]): row for row in quotes.to_dict("records")}

    # Old rows come first and win conflicts.
    assert list(keys[:5]) == [
        ("AP", "2024-01-02"),
        ("AP", "2024-01-03"),
        ("b", "2024-01-02"),
        ("CJ", "2024-01-04"),
        ("nr", "2024-01-05"),
    ]
    assert by_key[("AP", "2024-01-02")]["spot_price"] == "8500.0"
    assert by_key[("AP", "2024-01-02")]["url"] == "https://old.test/ap-0102"
    assert by_key[("CJ", "2024-01-04")]["spot_price"] == "10000.0"
    assert by_key[("CJ", "2024-01-04")]["url"] == "https://old.test/cj-0104"

    # New rows appended after history; first new duplicate wins.
    assert list(keys[5:]) == [("AP", "2024-01-04"), ("CJ", "2024-01-08")]
    assert by_key[("AP", "2024-01-04")]["url"] == "https://new.test/ap-new"
    assert by_key[("CJ", "2024-01-08")]["spot_price"] == "10200.0"
    assert by_key[("CJ", "2024-01-08")]["url"] == "https://new.test/cj-new"

    # Forbidden symbols, references and unnamed folders are absent.
    assert set(quotes["symbol"]) == {"AP", "b", "CJ", "nr"}
    assert "12345.0" not in set(quotes["spot_price"])
    assert ("b", "2024-01-03") not in by_key
    assert result["quotes"] == 7
    assert result["rows_conflict"] == 3

    conflicts = pd.read_csv(combined / "conflicts.csv", dtype=str, keep_default_na=False)
    assert list(conflicts.columns) == list(sc.CONFLICT_COLUMNS)
    assert len(conflicts) == 4
    ap_conflict = conflicts[
        (conflicts["symbol"] == "AP") & (conflicts["classification"] == "conflict")
    ].iloc[0]
    assert ap_conflict["kept_url"] == "https://old.test/ap-0102"
    assert ap_conflict["dropped_url"] == "https://new.test/ap-conflict"
    assert ap_conflict["kept_spot_price"] == "8500.0"
    assert ap_conflict["dropped_spot_price"] == "9999.0"
    assert "spot_price" in ap_conflict["differing_fields"]
    assert "url" in ap_conflict["differing_fields"]
    cj_old_conflict = conflicts[
        (conflicts["symbol"] == "CJ") & (conflicts["classification"] == "conflict")
    ].iloc[0]
    assert cj_old_conflict["kept_url"] == "https://old.test/cj-0104"
    assert cj_old_conflict["dropped_url"] == "https://new.test/cj-conflict-old"
    exact = conflicts[conflicts["classification"] == "exact_duplicate"]
    assert len(exact) == 1
    assert exact.iloc[0]["differing_fields"] == ""
    new_new = conflicts[
        (conflicts["symbol"] == "CJ") & (conflicts["classification"] == "conflict")
    ].iloc[1]
    assert new_new["kept_url"] == "https://new.test/cj-new"
    assert new_new["dropped_url"] == "https://new.test/cj-new-conflict"

    rejected = pd.read_csv(combined / "rejected.csv", dtype=str, keep_default_na=False)
    assert list(rejected.columns) == list(sc.REJECTED_COLUMNS)
    reasons = set(rejected["reason"])
    assert {
        "symbol_not_allowed",
        "symbol_not_approved_for_folder",
        "invalid_spot_price",
        "invalid_trade_date",
        "invalid_evidence_path",
        "references_not_allowed",
        "malformed_row",
    } <= reasons
    assert len(rejected[rejected["symbol"] == "lu"]) == 2

    provenance = pd.read_csv(combined / "provenance.csv", dtype=str, keep_default_na=False)
    assert list(provenance.columns) == list(sc.PROVENANCE_COLUMNS)
    prov_by_key = {(row["source_kind"], row["folder"]): row for row in provenance.to_dict("records")}
    assert ("accepted_history", "agri") in prov_by_key
    assert ("accepted_history", "metals") in prov_by_key
    assert ("accepted_history", "screened") in prov_by_key
    assert ("new", "agri") in prov_by_key
    assert ("new", "daily") in prov_by_key
    assert ("new", "ports") not in prov_by_key
    agri_prov = prov_by_key[("new", "agri")]
    assert agri_prov["path"].endswith("data/raw/rolling/spot8/agri/quotes.csv")
    assert agri_prov["rows_read"] == "10"
    assert agri_prov["rows_valid"] == "3"
    assert agri_prov["rows_kept"] == "1"
    assert agri_prov["rows_duplicate"] == "2"
    assert agri_prov["rows_conflict"] == "1"
    assert agri_prov["rows_rejected"] == "7"
    daily_prov = prov_by_key[("new", "daily")]
    assert daily_prov["rows_read"] == "3"
    assert daily_prov["rows_kept"] == "1"
    assert daily_prov["rows_duplicate"] == "2"
    assert daily_prov["rows_conflict"] == "2"
    assert daily_prov["rows_rejected"] == "0"
    old_agri = prov_by_key[("accepted_history", "agri")]
    assert old_agri["rows_read"] == "3"
    assert old_agri["rows_kept"] == "2"
    assert old_agri["rows_rejected"] == "1"

    audit = json.loads((combined / "audit.json").read_text(encoding="utf-8"))
    assert audit["quotes"] == 7
    assert audit["approvals"] == {"AP": "agri", "CJ": "daily"}


def test_combine_cli_and_argument_validation(tmp_path: Path) -> None:
    _make_combine_env(tmp_path)
    with pytest.raises(ValueError):
        sc.parse_add_sources("agri:lu")
    with pytest.raises(ValueError):
        sc.parse_add_sources("agri:sc")
    with pytest.raises(ValueError):
        sc.parse_add_sources("references:AP")
    with pytest.raises(ValueError):
        sc.parse_add_sources("verified:AP")
    with pytest.raises(ValueError):
        sc.parse_add_sources("agri:AP,agri:AP")
    with pytest.raises(ValueError):
        sc.parse_add_sources("")
    with pytest.raises(ValueError):
        sc.parse_add_sources("agri:AP,ports:b,missing")  # no colon

    rc = sc.main(["combine", "--add", "agri:AP", "--project-root", str(tmp_path)])
    assert rc == 0
    quotes = pd.read_csv(
        tmp_path / "data" / "raw" / "rolling" / "spot8" / "combined" / "quotes.csv",
        dtype=str,
        keep_default_na=False,
    )
    assert set(quotes["symbol"]) == {"AP", "b", "CJ", "nr"}
    # daily:CJ was not approved in this run, so its new rows must be absent.
    assert "https://new.test/cj-new" not in set(quotes["url"])

    rc = sc.main(["combine", "--add", "missing:AP", "--project-root", str(tmp_path)])
    assert rc == 1


def test_combined_quotes_are_accepted_by_build_spot8_basis(tmp_path: Path) -> None:
    spot8 = _make_combine_env(tmp_path)
    truth = []
    contracts = {
        "AP": ("CZCE.AP405", 8100.0),
        "CJ": ("CZCE.CJ405", 10100.0),
        "b": ("DCE.b2405", 3600.0),
        "nr": ("INE.nr2405", 12100.0),
    }
    for day in DAYS:
        for symbol, (contract, close) in contracts.items():
            truth.append(
                {
                    "trade_date": day,
                    "symbol": symbol,
                    "dominant_contract": contract,
                    "close_raw": close,
                    "return_status": "ok",
                }
            )
    truth_path = tmp_path / "data" / "processed" / "rolling" / "real_returns.parquet"
    truth_path.parent.mkdir(parents=True, exist_ok=True)
    truth_df = _truth_frame(truth)
    truth_df["return_status"] = "ok"
    truth_df.to_parquet(truth_path, index=False)

    sc.combine_quotes(add="agri:AP,daily:CJ", project_root=tmp_path)
    exchanges = {
        "AP": "CZCE",
        "CJ": "CZCE",
        "PK": "CZCE",
        "ao": "SHFE",
        "b": "DCE",
        "nr": "INE",
        "lu": "SHFE",
        "sc": "INE",
    }
    universe = {
        symbol: SimpleNamespace(exchange=exchanges[symbol], name=symbol, listing_date=None)
        for symbol in sc.ALL_SYMBOLS
    }
    summary = basis.build_spot8_basis(
        "combined:AP,combined:CJ,combined:PK,combined:ao,combined:b,combined:nr",
        project_root=tmp_path,
        verified_dir=tmp_path / "build_out",
        universe=universe,
    )
    assert summary["verified_ok"] is True
    assert summary["rows_accepted"] == 7
    assert summary["rows_rejected"] == 0
    accepted = pd.read_csv(tmp_path / "build_out" / "accepted_rows.csv")
    assert set(zip(accepted["symbol"], accepted["trade_date"], strict=True)) == {
        ("AP", "2024-01-02"),
        ("AP", "2024-01-03"),
        ("AP", "2024-01-04"),
        ("b", "2024-01-02"),
        ("CJ", "2024-01-04"),
        ("CJ", "2024-01-08"),
        ("nr", "2024-01-05"),
    }
    assert (spot8 / "combined" / "quotes.csv").is_file()
