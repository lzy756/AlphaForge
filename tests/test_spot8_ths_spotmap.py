"""Offline unit tests for scripts/spot8_ths_spotmap.py (suffix ths_spotmap)."""

from __future__ import annotations

import csv
import json
import re
import sys
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import spot8_ths_spotmap as ths  # noqa: E402

CALENDAR_DATES = [
    "2021-01-04",
    "2021-01-05",
    "2023-12-29",
    "2024-01-02",
    "2024-01-03",
    "2024-01-04",
    "2024-01-05",
    "2025-06-02",
    "2025-06-03",
    "2026-12-22",
    "2026-12-23",
    "2026-12-24",
    "2026-12-25",
]
WINDOW_DATES = [
    day
    for day in CALENDAR_DATES
    if "2024-01-01" <= day <= "2026-12-25"
]


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def accepted_row(
    symbol: str,
    trade_date: str,
    spot_price: str,
    evidence: str = "data/raw/rolling/spot8/screened/cache/old.html",
) -> dict:
    return {
        "symbol": symbol,
        "trade_date": trade_date,
        "spot_price": spot_price,
        "unit": "CNY/t",
        "published_at": f"{trade_date} 10:00:00",
        "source": "prior_source",
        "url": "https://example.invalid/prior",
        "grade": "prior",
        "location": "prior",
        "tax": "未注明",
        "evidence": evidence,
    }


def build_env(tmp_path: Path) -> dict:
    root = tmp_path
    raw = root / "data" / "raw" / "rolling" / "spot8"
    out = raw / "ths_spotmap"
    cache = out / "cache"
    verified = raw / "verified"
    processed = root / "data" / "processed" / "rolling"
    for directory in (cache, verified, processed):
        directory.mkdir(parents=True, exist_ok=True)

    rows = []
    for symbol in ths.SYMBOLS:
        for trade_date in CALENDAR_DATES:
            rows.append(
                {
                    "symbol": symbol,
                    "trade_date": trade_date,
                    "dominant_contract": f"{symbol}2401",
                    "close_raw": 1000.0,
                    "real_ret": 0.0,
                }
            )
    pd.DataFrame(rows).to_parquet(processed / "real_returns.parquet", index=False)

    accepted_rows = [
        accepted_row("PK", "2023-12-29", "8000"),
        accepted_row("PK", "2024-01-02", "8100"),
        accepted_row("PK", "2024-01-03", "8200"),
        accepted_row("PK", "2024-01-04", "8300"),
        accepted_row("PK", "2024-01-05", "8250"),
        accepted_row("b", "2024-01-02", "3900"),
        accepted_row("b", "2024-01-04", "4000"),
        accepted_row("ao", "2024-01-02", "3100"),
        accepted_row("ao", "2024-01-03", "3200"),
        accepted_row("nr", "2024-01-02", "13000"),
        accepted_row("AP", "2024-01-02", "8800"),
    ]
    write_csv(
        verified / "accepted_rows.csv",
        accepted_rows,
        ths.REFERENCE_FIELDS,
    )

    write_json(
        cache / "basis_configs.json",
        {
            "status_code": 0,
            "status_msg": "ok",
            "data": [
                {
                    "measure_id": config["measure_id"],
                    "index_id": config["index_id"],
                    "name": config["grade"],
                }
                for config in ths.SYMBOL_CONFIGS
            ],
        },
    )

    # PK: row-dict list with duplicates, invalid rows and a conflict date.
    pk_rows = [
        {"date": "2021-01-04", "value": 7000},
        {"date": "2023-12-29", "value": 8000},
        {"date": "2024-01-02", "value": 8100.005},
        {"date": "2024-01-03", "value": "8210"},
        {"date": "2024-01-04", "value": 8280},
        {"date": "2024-01-05", "value": 8300},
        {"date": "2024-01-05", "value": 8300},
        {"date": "2024-01-05", "value": 0},
        {"date": "2024-01-05", "value": "-5"},
        {"date": "not-a-date", "value": 8000},
        {"date": "2024-01-06", "value": 8000},
        {"date": "2025-06-02", "value": 9000},
        {"date": "2025-06-02", "value": 9001},
        {"date": "2026-12-25", "value": 9500},
    ]
    write_json(
        cache / "city_PK_3279122.json",
        {"status_code": 0, "status_msg": "ok", "data": {"list": pk_rows}},
    )

    # b: parallel date/value arrays.
    write_json(
        cache / "city_b_2842186.json",
        {
            "status_code": 0,
            "data": {
                "dates": ["2021-01-04", "2024-01-02", "2024-01-03"],
                "values": [3800, "3900", "3950.5"],
            },
        },
    )

    # ao: date-keyed mapping; 2024-01-06 is not a real_returns trading day.
    write_json(
        cache / "city_ao_4227274.json",
        {
            "code": 0,
            "data": {
                "2024-01-02": 3100,
                "2024-01-03": 3150,
                "2024-01-06": 9999,
            },
        },
    )

    # nr: list of two-element arrays under a nested data key.
    write_json(
        cache / "city_nr_2837066.json",
        {
            "status_code": 0,
            "data": {
                "spot": {
                    "list": [
                        ["2024-01-02", 13000],
                        ["2024-01-03", "13100元/吨"],
                    ]
                }
            },
        },
    )

    # lu: nested row objects, YYYYMMDD date, comma/unit formatted values.
    write_json(
        cache / "city_lu_6854047.json",
        {
            "status_code": 0,
            "data": {
                "series": {
                    "rows": [
                        {"trade_date": "20240102", "spot_price": "4,500.00"},
                        {"trade_date": "2024-01-03", "spot_price": 4550},
                        {"trade_date": "2024-01-04", "spot_price": "0"},
                    ]
                }
            },
        },
    )

    return {
        "root": root,
        "out": out,
        "cache": cache,
        "accepted": verified / "accepted_rows.csv",
        "real_returns": processed / "real_returns.parquet",
    }


@pytest.fixture()
def env(tmp_path):
    return build_env(tmp_path)


def load_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def test_offline_collect_outputs_time_lock_and_provenance(env):
    result = ths.collect(root=env["root"])
    written = ths.write_outputs(result)

    assert written["references"] == env["out"] / "references.csv"
    assert written["candidate_series"] == env["out"] / "candidate_series.csv"
    assert written["overlap_audit"] == env["out"] / "overlap_audit.json"
    assert written["audit"] == env["out"] / "audit.json"
    assert env["out"].is_dir()
    assert not (env["out"] / "quotes.csv").exists()

    with (env["out"] / "references.csv").open(encoding="utf-8", newline="") as fh:
        references = list(csv.DictReader(fh))
    assert references
    assert len(references) == result["audit"]["totals"]["references_rows"]
    for row in references:
        assert row["published_at"] == ""
        assert row["reason"] == "api_date_only_no_row_timestamp"
        assert row["evidence"].startswith(ths.OWN_EVIDENCE_PREFIX)
        assert "\\" not in row["evidence"]
        assert (env["root"] / row["evidence"]).exists()
        assert float(row["spot_price"]) > 0
        assert row["url"].startswith(ths.API_BASE_URL)
        assert row["unit"] == "CNY/t"
        assert row["tax"] == ths.TAX
        assert row["location"] and row["grade"] and row["source"]

    with (env["out"] / "candidate_series.csv").open(
        encoding="utf-8", newline=""
    ) as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ths.CANDIDATE_FIELDS
        candidates = list(reader)
    assert candidates
    keys = [(row["symbol"], row["trade_date"]) for row in candidates]
    assert len(keys) == len(set(keys))
    for row in candidates:
        assert row["evidence"].startswith(ths.OWN_EVIDENCE_PREFIX)
        assert (env["root"] / row["evidence"]).exists()
        assert float(row["spot_price"]) > 0
        assert row["in_2024_2026_calendar"] in ("True", "False")
        expected_flag = row["trade_date"] in WINDOW_DATES
        assert row["in_2024_2026_calendar"] == str(expected_flag)

    audit = load_json(env["out"] / "audit.json")
    assert audit["suffix"] == "ths_spotmap"
    assert audit["time_lock"]["published_at_fabricated"] is False
    assert audit["time_lock"]["quotes_csv_written"] is False
    assert audit["reference_reasons"] == {
        "api_date_only_no_row_timestamp": len(references)
    }
    assert audit["checks"] == {
        key: value
        for key, value in audit["checks"].items()
        if value is True
    }
    assert audit["checks"]["time_lock_no_fabricated_timestamps"] is True
    assert audit["checks"]["all_references_published_at_empty"] is True
    assert audit["checks"]["all_references_reason_api_date_only"] is True
    assert audit["checks"]["no_quotes_csv_output"] is True
    assert audit["checks"]["all_evidence_files_exist"] is True
    assert audit["checks"]["all_cache_files_under_cache_prefix"] is True
    assert audit["paths"]["references"] == (
        "data/raw/rolling/spot8/ths_spotmap/references.csv"
    )
    assert audit["cache"]["basis_configs"]["exists"] is True
    assert audit["cache"]["missing_files"] == []
    assert audit["cache"]["invalid_files"] == []


def test_pk_valid_dedup_conflict_and_audit_counts(env):
    result = ths.collect(root=env["root"])
    audit = result["audit"]
    stats = audit["per_symbol"]["PK"]

    # 14 raw rows: 1 bad date, 2 bad prices, 1 non-trading date, 2 conflicts.
    assert stats["raw_rows"] == 14
    assert stats["invalid_date_rows"] == 1
    assert stats["invalid_price_rows"] == 2
    assert stats["non_trading_day_rows"] == 1
    assert stats["conflict_dates"] == 1
    assert stats["conflict_date_examples"] == ["2025-06-02"]
    assert stats["duplicate_valid_rows"] == 2
    # Valid rows: 2021-01-04, 2023-12-29, 2024-01-02..05 (4 + duplicate),
    # 2025-06-02 x2, 2026-12-25. Bad price rows are excluded.
    assert stats["valid_rows"] == 10
    assert stats["references_rows"] == 10
    # Conflict date excluded, duplicate deduplicated.
    assert stats["candidate_rows"] == 7
    assert stats["min_trade_date"] == "2021-01-04"
    assert stats["max_trade_date"] == "2026-12-25"
    assert stats["min_valid_date"] == "2021-01-04"
    assert stats["max_valid_date"] == "2026-12-25"
    assert stats["candidate_rows_2024_2026"] == 5

    pk_candidates = [
        row for row in result["candidate_series"] if row["symbol"] == "PK"
    ]
    dates = [row["trade_date"] for row in pk_candidates]
    assert dates == [
        "2021-01-04",
        "2023-12-29",
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
        "2026-12-25",
    ]
    flags = {
        row["trade_date"]: row["in_2024_2026_calendar"]
        for row in pk_candidates
    }
    assert flags["2021-01-04"] is False
    assert flags["2023-12-29"] is False
    assert flags["2024-01-02"] is True
    assert flags["2026-12-25"] is True
    assert "2025-06-02" not in dates

    # References still retain both conflicting valid rows.
    pk_refs = [
        row for row in result["references"] if row["symbol"] == "PK"
    ]
    assert sum(1 for row in pk_refs if row["trade_date"] == "2025-06-02") == 2
    assert sum(1 for row in pk_refs if row["trade_date"] == "2024-01-05") == 2


def test_pk_overlap_audit_metrics_and_direction(env):
    result = ths.collect(root=env["root"])
    overlap = result["overlap_audit"]
    assert overlap["accepted_rows_file"] == (
        "data/raw/rolling/spot8/verified/accepted_rows.csv"
    )
    assert overlap["candidate_series_file"] == (
        "data/raw/rolling/spot8/ths_spotmap/candidate_series.csv"
    )
    assert overlap["window"] == {"start": "2024-01-01", "end": "2026-12-25"}
    pk = overlap["symbols"]["PK"]

    assert pk["overlap_count"] == 5
    assert pk["overlap_dates"] == [
        "2023-12-29",
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
    ]
    expected_abs = [
        Decimal("0"),
        Decimal("0.005"),
        Decimal("10"),
        Decimal("20"),
        Decimal("50"),
    ]
    expected_pct = [
        Decimal("0"),
        Decimal("0.005") / Decimal("8100") * Decimal(100),
        Decimal("10") / Decimal("8200") * Decimal(100),
        Decimal("-20") / Decimal("8300") * Decimal(100),
        Decimal("50") / Decimal("8250") * Decimal(100),
    ]
    assert pk["exact_match_count"] == 2
    assert pk["exact_match_count_2024_2026"] == 1
    assert pk["mean_abs_diff"] == pytest.approx(
        round(float(sum(expected_abs) / len(expected_abs)), 6)
    )
    assert pk["median_diff"] == pytest.approx(0.005)
    assert pk["max_abs_diff"] == pytest.approx(50.0)
    assert pk["mean_pct_diff"] == pytest.approx(
        round(float(sum(expected_pct) / len(expected_pct)), 6)
    )
    assert pk["direction_agreement_rate"] == pytest.approx(0.75)
    assert pk["direction_agreement"]["consecutive_pairs"] == 4
    assert pk["direction_agreement"]["same_sign"] == 3
    assert pk["direction_agreement"]["opposite_sign"] == 1
    assert pk["direction_agreement"]["zero_or_missing_change"] == 0
    assert pk["exact_match_tolerance"] == 0.01
    assert len(pk["comparisons"]) == 5
    assert pk["comparisons"][1]["exact_match_within_0.01"] is True
    assert pk["comparisons"][2]["exact_match_within_0.01"] is False

    coverage = pk["coverage_2024_2026"]
    assert coverage["calendar_days"] == len(WINDOW_DATES)
    assert coverage["candidate_count"] == 5
    assert coverage["candidate_coverage_rate"] == pytest.approx(0.5)
    assert coverage["accepted_count"] == 4
    assert coverage["accepted_coverage_rate"] == pytest.approx(0.4)
    assert coverage["overlap_count"] == 4
    assert coverage["candidate_only_count"] == 1
    assert coverage["accepted_only_count"] == 0
    assert coverage["missing_candidate_calendar_days"] == 5
    assert pk["candidate_rows_2024_2026"] == 5
    assert pk["accepted_rows_2024_2026"] == 4

    # Other symbols use different response shapes and still parse correctly.
    assert overlap["symbols"]["b"]["overlap_count"] == 1
    assert overlap["symbols"]["b"]["exact_match_count"] == 1
    assert overlap["symbols"]["b"]["coverage_2024_2026"]["accepted_only_count"] == 1
    assert overlap["symbols"]["ao"]["overlap_count"] == 2
    assert overlap["symbols"]["ao"]["exact_match_count"] == 1
    assert overlap["symbols"]["nr"]["overlap_count"] == 1
    assert overlap["symbols"]["nr"]["exact_match_count"] == 1
    assert overlap["symbols"]["lu"]["overlap_count"] == 0
    assert overlap["symbols"]["lu"]["mean_abs_diff"] is None
    assert overlap["symbols"]["lu"]["direction_agreement_rate"] is None


def test_different_response_shapes_are_extracted(env):
    result = ths.collect(root=env["root"])
    audit = result["audit"]

    assert audit["per_symbol"]["b"]["raw_rows"] == 3
    assert audit["per_symbol"]["b"]["candidate_rows"] == 3
    assert audit["per_symbol"]["b"]["invalid_price_rows"] == 0

    assert audit["per_symbol"]["ao"]["candidate_rows"] == 2
    assert audit["per_symbol"]["ao"]["non_trading_day_rows"] == 1

    assert audit["per_symbol"]["nr"]["candidate_rows"] == 2
    nr_prices = {
        row["trade_date"]: row["spot_price"]
        for row in result["candidate_series"]
        if row["symbol"] == "nr"
    }
    assert nr_prices == {"2024-01-02": "13000", "2024-01-03": "13100"}

    assert audit["per_symbol"]["lu"]["candidate_rows"] == 2
    assert audit["per_symbol"]["lu"]["invalid_price_rows"] == 1
    lu_prices = {
        row["trade_date"]: row["spot_price"]
        for row in result["candidate_series"]
        if row["symbol"] == "lu"
    }
    assert lu_prices == {"2024-01-02": "4500", "2024-01-03": "4550"}


def test_extract_spot_rows_supported_shapes():
    shapes = [
        {"status_code": 0, "data": [{"date": "2024-01-02", "value": 10}]},
        {"data": {"rows": [{"trade_date": "20240102", "spot_price": "10"}]}},
        {"data": {"dates": ["2024-01-02"], "values": [10]}},
        {"data": {"list": [["2024-01-02", 10]]}},
        {"data": {"2024-01-02": 10}},
        {"date": "2024-01-02", "value": 10},
        {
            "data": {
                "spot": [
                    {"x": 1704124800000, "y": 10},
                ]
            }
        },
    ]
    for payload in shapes:
        rows = ths.extract_spot_rows(payload)
        assert rows, payload
        assert ths.normalize_date(rows[0][0]) == "2024-01-02", payload
        assert ths.parse_price(rows[0][1]) == 10.0, payload

    # Invalid rows are still extracted when the main list has parseable dates.
    rows = ths.extract_spot_rows(
        {
            "data": {
                "list": [
                    {"date": "2024-01-02", "value": 0},
                    {"date": "2024-01-03", "value": None},
                ]
            }
        }
    )
    assert len(rows) == 2
    assert ths.parse_price(rows[0][1]) is None
    assert ths.extract_spot_rows({"status_code": 0, "data": []}) == []


def test_parse_date_price_and_api_code_helpers():
    assert ths.normalize_date("2024-01-02") == "2024-01-02"
    assert ths.normalize_date("2024/1/2") == "2024-01-02"
    assert ths.normalize_date("2024年1月2日") == "2024-01-02"
    assert ths.normalize_date("20240102") == "2024-01-02"
    assert ths.normalize_date("2024-01-02 15:30:00") == "2024-01-02"
    assert ths.normalize_date(1704124800) == "2024-01-02"
    assert ths.normalize_date(1704124800000) == "2024-01-02"
    assert ths.normalize_date("not-a-date") is None
    assert ths.normalize_date("2024-02-30") is None

    assert ths.parse_price("8,200.5") == 8200.5
    assert ths.parse_price("8200元/吨") == 8200.0
    assert ths.parse_price(8200) == 8200.0
    assert ths.parse_price("0") is None
    assert ths.parse_price("-1") is None
    assert ths.parse_price("nan") is None
    assert ths.parse_price(float("inf")) is None
    assert ths.parse_price(True) is None

    assert ths.extract_api_code({"status_code": 0}) == 0
    assert ths.extract_api_code({"code": 0}) == 0
    assert ths.extract_api_code({"data": []}) is None
    assert ths.api_code_ok({"status_code": 0}) is True
    assert ths.api_code_ok({"status_code": "0"}) is True
    assert ths.api_code_ok({"code": 1001}) is False
    assert ths.api_code_ok({"success": False}) is False
    assert ths.is_evidence_under_cache(
        "data/raw/rolling/spot8/ths_spotmap/cache/city_PK_3279122.json"
    )
    assert not ths.is_evidence_under_cache("./data/raw/rolling/spot8/ths_spotmap/cache/a.json")
    assert not ths.is_evidence_under_cache(
        "data/raw/rolling/spot8/ths_spotmap/cache/../a.json"
    )
    assert not ths.is_evidence_under_cache("/abs/cache/a.json")


def test_missing_invalid_and_nonzero_code_cache_files(env):
    (env["cache"] / "city_PK_3279122.json").unlink()
    (env["cache"] / "city_b_2842186.json").write_text(
        "{not valid json", encoding="utf-8"
    )
    write_json(
        env["cache"] / "city_ao_4227274.json",
        {"status_code": 9, "status_msg": "error", "data": []},
    )
    write_json(
        env["cache"] / "city_nr_2837066.json",
        {"code": 1001, "msg": "fail"},
    )

    result = ths.collect(root=env["root"])
    audit = result["audit"]

    assert audit["per_symbol"]["PK"]["errors"] == ["missing_cache"]
    assert audit["per_symbol"]["PK"]["candidate_rows"] == 0
    assert audit["per_symbol"]["b"]["errors"] == ["invalid_json"]
    assert audit["per_symbol"]["ao"]["errors"] == ["api_code_9"]
    assert audit["per_symbol"]["nr"]["errors"] == ["api_code_1001"]
    assert "data/raw/rolling/spot8/ths_spotmap/cache/city_PK_3279122.json" in (
        audit["cache"]["missing_files"]
    )
    invalid = set(audit["cache"]["invalid_files"])
    assert "data/raw/rolling/spot8/ths_spotmap/cache/city_b_2842186.json" in invalid
    assert "data/raw/rolling/spot8/ths_spotmap/cache/city_ao_4227274.json" in invalid
    assert audit["checks"]["all_cache_files_present"] is False
    assert audit["checks"]["time_lock_no_fabricated_timestamps"] is True
    assert audit["checks"]["all_reference_evidence_under_cache"] is True
    assert audit["checks"]["no_quotes_csv_output"] is True

    # lu is unaffected and still collected.
    assert audit["per_symbol"]["lu"]["candidate_rows"] == 2


def test_captcha_cached_payload_is_rejected(env):
    (env["cache"] / "city_lu_6854047.json").write_text(
        "<html>请完成验证码安全验证 captcha</html>", encoding="utf-8"
    )
    result = ths.collect(root=env["root"])
    assert result["audit"]["per_symbol"]["lu"]["errors"] == ["captcha_or_blocked"]
    assert result["audit"]["per_symbol"]["lu"]["candidate_rows"] == 0


def test_missing_calendar_rejects_all_rows(tmp_path):
    root = tmp_path
    out = root / "data" / "raw" / "rolling" / "spot8" / "ths_spotmap"
    cache = out / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    write_json(cache / "basis_configs.json", {"status_code": 0, "data": []})
    write_json(
        cache / "city_PK_3279122.json",
        {"status_code": 0, "data": [{"date": "2024-01-02", "value": 8100}]},
    )
    result = ths.collect(root=root)
    audit = result["audit"]
    assert audit["checks"]["calendar_available"] is False
    assert audit["per_symbol"]["PK"]["non_trading_day_rows"] == 1
    assert audit["per_symbol"]["PK"]["candidate_rows"] == 0
    assert result["candidate_series"] == []


class FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        text: str = "",
        url: str = "",
        content: bytes | None = None,
    ) -> None:
        self.status_code = status_code
        self.text = text
        self.url = url
        self.content = content if content is not None else text.encode("utf-8")


class FakeSession:
    def __init__(self, responses: list[FakeResponse] | None = None) -> None:
        self.responses = list(responses or [])
        self.calls: list[dict] = []
        self.trust_env = True

    def get(self, url: str, timeout: float | None = None):
        self.calls.append({"url": url, "timeout": timeout})
        if not self.responses:
            raise AssertionError("unexpected extra HTTP request")
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def success_responses() -> list[FakeResponse]:
    return [
        FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
    ]


def test_fetch_all_serial_order_trust_env_and_atomic_cache(tmp_path):
    root = tmp_path
    cache = root / "data" / "raw" / "rolling" / "spot8" / "ths_spotmap" / "cache"
    session = FakeSession(success_responses())
    report = ths.fetch_all(
        session=session,
        root=root,
        delay=0,
        timeout=12.5,
    )

    assert report["requested"] == 6
    assert report["fetched"] == 6
    assert report["stopped"] is False
    assert report["stopped_reason"] == ""
    assert report["trust_env"] is False
    assert session.trust_env is False
    assert len(session.calls) == 6
    assert session.calls[0]["url"] == ths.BASIS_CONFIGS_URL
    assert all(call["timeout"] == 12.5 for call in session.calls)
    expected_urls = [ths.city_spot_url(symbol) for symbol in ths.SYMBOLS]
    assert [call["url"] for call in session.calls[1:]] == expected_urls
    assert ths.city_spot_url("PK") == (
        "https://fupage.10jqka.com.cn/futgwapi/api/market/spot_map/v1/"
        "get_city_spot?measure_id=7384673859250685456&index_id=3279122"
    )

    assert (cache / "basis_configs.json").exists()
    for symbol in ths.SYMBOLS:
        assert (cache / ths.city_cache_filename(symbol)).exists()
    assert list(cache.glob("*.tmp")) == []
    assert list(cache.glob(".*.tmp")) == []
    assert report["missing"] == []
    assert all(record.get("fetched") is True for record in report["records"])


def test_fetch_all_uses_default_delay_between_requests(tmp_path, monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(ths.time, "sleep", lambda seconds: sleeps.append(seconds))
    session = FakeSession(success_responses())
    report = ths.fetch_all(session=session, root=tmp_path, delay=0.5)
    assert report["fetched"] == 6
    assert sleeps == [0.5] * 5


def test_fetch_all_stops_on_non_200(tmp_path):
    root = tmp_path
    cache = root / "data" / "raw" / "rolling" / "spot8" / "ths_spotmap" / "cache"
    session = FakeSession(
        [
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
            FakeResponse(503, "upstream unavailable"),
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        ]
    )
    report = ths.fetch_all(session=session, root=root, delay=0)
    assert report["stopped"] is True
    assert report["stopped_reason"] == "http_503"
    assert report["fetched"] == 1
    assert len(session.calls) == 2
    assert (cache / "basis_configs.json").exists()
    assert not (cache / ths.city_cache_filename("PK")).exists()
    assert report["records"][-1]["error"] == "http_503"


def test_fetch_all_stops_on_nonzero_api_code(tmp_path):
    root = tmp_path
    cache = root / "data" / "raw" / "rolling" / "spot8" / "ths_spotmap" / "cache"
    session = FakeSession(
        [
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
            FakeResponse(
                200,
                json.dumps({"status_code": 7, "status_msg": "bad id", "data": []}),
            ),
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
        ]
    )
    report = ths.fetch_all(session=session, root=root, delay=0)
    assert report["stopped"] is True
    assert report["stopped_reason"] == "api_code_7"
    assert report["fetched"] == 1
    assert len(session.calls) == 2
    assert not (cache / ths.city_cache_filename("PK")).exists()


def test_fetch_all_stops_on_captcha(tmp_path):
    root = tmp_path
    cache = root / "data" / "raw" / "rolling" / "spot8" / "ths_spotmap" / "cache"
    session = FakeSession(
        [
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
            FakeResponse(200, "<html>请输入验证码 captcha</html>"),
        ]
    )
    report = ths.fetch_all(session=session, root=root, delay=0)
    assert report["stopped"] is True
    assert report["stopped_reason"] == "captcha_or_blocked"
    assert report["fetched"] == 1
    assert len(session.calls) == 2
    assert not (cache / ths.city_cache_filename("PK")).exists()


def test_fetch_all_stops_on_invalid_json_and_request_error(tmp_path):
    root = tmp_path
    session = FakeSession(
        [
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
            FakeResponse(200, "not json"),
        ]
    )
    report = ths.fetch_all(session=session, root=root, delay=0)
    assert report["stopped_reason"] == "invalid_json"
    assert report["fetched"] == 1

    error_session = FakeSession(
        [
            FakeResponse(200, json.dumps({"status_code": 0, "data": []})),
            RuntimeError("boom"),
        ]
    )
    error_report = ths.fetch_all(session=error_session, root=tmp_path, delay=0)
    assert error_report["stopped_reason"] == "request_error:RuntimeError"
    assert error_report["fetched"] == 1


def test_main_offline_writes_outputs_and_no_write(tmp_path, capsys):
    env = build_env(tmp_path)
    rc = ths.main(["--root", str(env["root"]), "--delay", "0"])
    assert rc == 0
    assert (env["out"] / "references.csv").exists()
    assert (env["out"] / "candidate_series.csv").exists()
    assert (env["out"] / "overlap_audit.json").exists()
    assert (env["out"] / "audit.json").exists()
    assert not (env["out"] / "quotes.csv").exists()
    captured = capsys.readouterr()
    assert "ths_spotmap" in captured.out

    fresh = build_env(tmp_path / "second")
    (fresh["out"] / "references.csv").unlink(missing_ok=True)
    rc = ths.main(["--root", str(fresh["root"]), "--no-write"])
    assert rc == 0
    assert not (fresh["out"] / "references.csv").exists()


def test_collect_supports_module_global_path_overrides(tmp_path, monkeypatch):
    env = build_env(tmp_path)
    monkeypatch.setattr(ths, "PROJECT_ROOT", env["root"])
    monkeypatch.setattr(ths, "RAW_ROOT", env["root"] / "data" / "raw" / "rolling" / "spot8")
    monkeypatch.setattr(ths, "OUT_DIR", env["out"])
    monkeypatch.setattr(ths, "CACHE_DIR", env["cache"])
    monkeypatch.setattr(ths, "ACCEPTED_ROWS", env["accepted"])
    monkeypatch.setattr(ths, "REAL_RETURNS", env["real_returns"])
    monkeypatch.setattr(ths, "REFERENCES_PATH", env["out"] / "references.csv")
    monkeypatch.setattr(ths, "CANDIDATE_SERIES_PATH", env["out"] / "candidate_series.csv")
    monkeypatch.setattr(ths, "OVERLAP_AUDIT_PATH", env["out"] / "overlap_audit.json")
    monkeypatch.setattr(ths, "AUDIT_PATH", env["out"] / "audit.json")

    result = ths.collect()
    ths.write_outputs(result)
    assert result["audit"]["totals"]["candidate_rows"] == 16
    assert (env["out"] / "candidate_series.csv").exists()
    assert (env["out"] / "audit.json").exists()
    assert all(
        row["evidence"].startswith(ths.OWN_EVIDENCE_PREFIX)
        for row in result["candidate_series"]
    )


def test_default_mode_never_writes_approved_basis(tmp_path):
    env = build_env(tmp_path)
    assert ths.main(["--root", str(env["root"])]) == 0
    assert (env["out"] / "references.csv").exists()
    assert (env["out"] / "candidate_series.csv").exists()
    assert (env["out"] / "audit.json").exists()
    assert not (env["out"] / "approved_project_basis.parquet").exists()
    assert not (env["out"] / "approved_audit.json").exists()
    assert not (env["out"] / "quotes.csv").exists()

    # Supplying approval flags without --build-approved-basis remains a no-op.
    fresh = build_env(tmp_path / "flags_without_opt_in")
    rc = ths.main(
        [
            "--root",
            str(fresh["root"]),
            "--approve-symbols",
            "PK,ao",
            "--supersede-spot8-symbols",
            "ao",
        ]
    )
    assert rc == 0
    assert not (fresh["out"] / "approved_project_basis.parquet").exists()
    assert not (fresh["out"] / "approved_audit.json").exists()
    assert not (fresh["out"] / "quotes.csv").exists()


def test_build_approved_basis_schema_math_lock_listing_and_audit(tmp_path):
    env = build_env(tmp_path)
    truth = pd.read_parquet(env["real_returns"])
    truth["close_raw"] = truth["close_raw"].astype(float)
    truth["dominant_contract"] = truth["dominant_contract"].astype(str)
    extra = pd.DataFrame(
        [
            {
                "symbol": "b",
                "trade_date": "2015-01-02",
                "dominant_contract": "b1501",
                "close_raw": 3700.0,
                "real_ret": 0.0,
            },
            {
                "symbol": "b",
                "trade_date": "2015-01-05",
                "dominant_contract": "b1501",
                "close_raw": 3710.0,
                "real_ret": 0.0,
            },
        ]
    )
    truth = pd.concat([truth, extra], ignore_index=True)

    def set_truth(symbol: str, trade_date: str, **values) -> None:
        mask = (truth["symbol"] == symbol) & (
            truth["trade_date"].astype(str).str[:10] == trade_date
        )
        assert int(mask.sum()) == 1
        for column, value in values.items():
            truth.loc[mask, column] = value

    set_truth("PK", "2024-01-02", close_raw=9000.0, dominant_contract="PK2401")
    set_truth("b", "2024-01-02", close_raw=4100.0, dominant_contract="b2401")
    set_truth("ao", "2024-01-02", close_raw=3300.0, dominant_contract="ao2401")
    set_truth("ao", "2024-01-03", close_raw=0.0)
    set_truth("nr", "2024-01-02", close_raw=13500.0, dominant_contract="nr2401")
    set_truth("nr", "2024-01-03", dominant_contract="")
    truth.to_parquet(env["real_returns"], index=False)

    write_json(
        env["cache"] / "city_b_2842186.json",
        {
            "status_code": 0,
            "data": {
                "dates": [
                    "2015-01-02",
                    "2015-01-05",
                    "2021-01-04",
                    "2024-01-02",
                    "2024-01-03",
                ],
                "values": [3700, 3710, 3800, "3900", "3950.5"],
            },
        },
    )

    universe = {
        "PK": {"name": "花生", "listing_date": "2021-02-01"},
        "b": {"name": "黄大豆2号", "listing_date": "2004-12-22"},
        "ao": {"name": "氧化铝", "listing_date": "2023-06-19"},
        "nr": {"listing_date": "2019-08-12"},
        "lu": {"name": "低硫燃料油", "listing_date": "2020-06-22"},
    }
    summary = ths.build_approved_basis(
        "b,PK,ao,nr",
        supersede_spot8_symbols="nr,ao",
        root=env["root"],
        universe=universe,
    )

    parquet_path = env["out"] / "approved_project_basis.parquet"
    audit_path = env["out"] / "approved_audit.json"
    assert parquet_path.exists()
    assert audit_path.exists()
    assert not (env["out"] / "quotes.csv").exists()
    assert summary["approved_symbols"] == ["PK", "ao", "b", "nr"]
    assert summary["supersede_spot8_symbols"] == ["ao", "nr"]
    assert summary["rows"] == 12
    assert summary["min_trade_date"] == "2015-01-05"
    assert summary["max_trade_date"] == "2026-12-25"

    frame = pd.read_parquet(parquet_path)
    assert list(frame.columns) == list(ths.SPOT_BASIS_SCHEMA)
    empty = ths.empty_dataframe(ths.SPOT_BASIS_SCHEMA)
    assert frame.dtypes.to_dict() == empty.dtypes.to_dict()
    assert len(frame) == 12
    assert not frame.duplicated(subset=ths.SPOT_BASIS_PK).any()
    ordered = sorted(
        zip(
            frame["trade_date"].dt.strftime("%Y-%m-%d"),
            frame["symbol"],
        )
    )
    actual = list(
        zip(frame["trade_date"].dt.strftime("%Y-%m-%d"), frame["symbol"])
    )
    assert actual == ordered
    assert "lu" not in set(frame["symbol"])

    # 18:00 China availability lock only; no fabricated publication timestamps.
    assert frame["available_at"].eq(
        frame["trade_date"] + pd.Timedelta(hours=18)
    ).all()
    assert (frame["available_at"].dt.strftime("%H:%M:%S") == "18:00:00").all()
    assert frame["near_contract"].isna().all()
    for column in ("near_price", "near_basis", "near_basis_rate"):
        assert frame[column].isna().all()

    pk_row = frame[
        (frame["symbol"] == "PK")
        & (frame["trade_date"].dt.strftime("%Y-%m-%d") == "2024-01-02")
    ].iloc[0]
    assert pk_row["raw_symbol"] == "花生"
    assert pk_row["spot_price"] == pytest.approx(8100.005)
    assert pk_row["dom_contract"] == "PK2401"
    assert pk_row["dom_price"] == pytest.approx(9000.0)
    assert pk_row["dom_basis"] == pytest.approx(9000.0 - 8100.005)
    assert pk_row["dom_basis_rate"] == pytest.approx(9000.0 / 8100.005 - 1.0)
    assert pk_row["source"] == "ths_spotmap_PK_临沂"

    b_row = frame[
        (frame["symbol"] == "b")
        & (frame["trade_date"].dt.strftime("%Y-%m-%d") == "2024-01-02")
    ].iloc[0]
    assert b_row["raw_symbol"] == "黄大豆2号"
    assert b_row["spot_price"] == pytest.approx(3900.0)
    assert b_row["dom_basis"] == pytest.approx(200.0)
    assert b_row["dom_basis_rate"] == pytest.approx(4100.0 / 3900.0 - 1.0)
    assert b_row["source"] == "ths_spotmap_b_日照港"

    nr_row = frame[
        (frame["symbol"] == "nr")
        & (frame["trade_date"].dt.strftime("%Y-%m-%d") == "2024-01-02")
    ].iloc[0]
    assert nr_row["raw_symbol"] == "nr"  # fallback to symbol when name missing
    assert nr_row["source"] == "ths_spotmap_nr_泰国"

    audit = load_json(audit_path)
    assert audit["verified_ok"] is True
    assert audit["date_only_api_approved_under_1800_lock"] is True
    assert audit["approved_symbols"] == ["PK", "ao", "b", "nr"]
    assert audit["supersede_spot8_symbols"] == ["ao", "nr"]
    assert audit["rows"] == 12
    assert audit["min_trade_date"] == "2015-01-05"
    assert audit["max_trade_date"] == "2026-12-25"
    assert audit["per_symbol"]["PK"]["rows"] == 6
    assert audit["per_symbol"]["PK"]["min_trade_date"] == "2023-12-29"
    assert audit["per_symbol"]["PK"]["max_trade_date"] == "2026-12-25"
    assert audit["per_symbol"]["PK"]["sources"] == [
        ths.BENCHMARKS["PK"]["source"]
    ]
    assert audit["per_symbol"]["PK"]["locations"] == ["临沂"]
    assert audit["per_symbol"]["PK"]["grades"] == [
        ths.BENCHMARKS["PK"]["grade"]
    ]
    assert audit["per_symbol"]["PK"]["basis_sources"] == ["ths_spotmap_PK_临沂"]
    assert audit["per_symbol"]["b"]["rows"] == 4
    assert audit["per_symbol"]["b"]["min_trade_date"] == "2015-01-05"
    assert audit["per_symbol"]["ao"]["rows"] == 1
    assert audit["per_symbol"]["nr"]["rows"] == 1
    assert sum(item["rows"] for item in audit["per_symbol"].values()) == 12
    assert audit["skipped_reasons"]["before_listing_date"] == 1
    assert audit["skipped_reasons"]["outside_target_window"] == 1
    assert audit["skipped_reasons"]["invalid_local_close"] == 1
    assert audit["skipped_reasons"]["invalid_local_contract"] == 1
    assert audit["per_symbol"]["PK"]["skipped_reasons"] == {
        "before_listing_date": 1,
        "conflicting_spot_price": 1,
        "duplicate_symbol_trade_date": 2,
        "invalid_spot_price": 2,
        "invalid_trade_date": 1,
        "non_trading_day": 1,
    }
    assert audit["time_lock"]["published_at_fabricated"] is False
    assert audit["time_lock"]["quotes_csv_written"] is False
    assert "published_at" not in audit
    serialized = json.dumps(audit, ensure_ascii=False)
    assert re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", serialized) is None


def test_build_approved_basis_validation_errors(tmp_path):
    env = build_env(tmp_path)
    with pytest.raises(ValueError, match="unknown symbol"):
        ths.build_approved_basis("PK,AP", root=env["root"])
    with pytest.raises(ValueError, match="unknown symbol"):
        ths.build_approved_basis(
            ("PK", "b"), supersede_spot8_symbols="AP", root=env["root"]
        )
    with pytest.raises(ValueError, match="subset"):
        ths.build_approved_basis(
            ("PK", "b"), supersede_spot8_symbols=("lu",), root=env["root"]
        )
    with pytest.raises(ValueError, match="at least one"):
        ths.build_approved_basis("", root=env["root"])
    with pytest.raises(ValueError, match="universe"):
        ths.build_approved_basis(
            ("PK",),
            root=env["root"],
            universe={"b": {"name": "黄大豆2号", "listing_date": "2004-12-22"}},
        )
    assert not (env["out"] / "approved_project_basis.parquet").exists()
    assert not (env["out"] / "approved_audit.json").exists()

    assert (
        ths.main(
            [
                "--root",
                str(env["root"]),
                "--build-approved-basis",
                "--approve-symbols",
                "AP",
            ]
        )
        == 1
    )
    assert (
        ths.main(
            [
                "--root",
                str(env["root"]),
                "--build-approved-basis",
                "--approve-symbols",
                "PK,b",
                "--supersede-spot8-symbols",
                "lu",
            ]
        )
        == 1
    )
    assert not (env["out"] / "approved_project_basis.parquet").exists()
    assert not (env["out"] / "approved_audit.json").exists()
    assert not (env["out"] / "quotes.csv").exists()


def test_main_build_approved_basis_cli_opt_in(tmp_path):
    env = build_env(tmp_path)
    rc = ths.main(
        ["--root", str(env["root"]), "--delay", "0", "--build-approved-basis"]
    )
    assert rc == 0
    parquet_path = env["out"] / "approved_project_basis.parquet"
    audit_path = env["out"] / "approved_audit.json"
    assert parquet_path.exists()
    assert audit_path.exists()
    assert not (env["out"] / "quotes.csv").exists()

    frame = pd.read_parquet(parquet_path)
    assert set(frame["symbol"]) == {"PK", "ao", "b", "nr"}
    assert len(frame) == 13
    pk_dates = set(
        frame.loc[frame["symbol"] == "PK", "trade_date"].dt.strftime("%Y-%m-%d")
    )
    assert "2021-01-04" not in pk_dates
    assert "2023-12-29" in pk_dates
    audit = load_json(audit_path)
    assert audit["approved_symbols"] == ["PK", "ao", "b", "nr"]
    assert audit["supersede_spot8_symbols"] == []
    assert audit["skipped_reasons"]["before_listing_date"] == 1

    fresh = build_env(tmp_path / "custom_subset")
    rc = ths.main(
        [
            "--root",
            str(fresh["root"]),
            "--delay",
            "0",
            "--build-approved-basis",
            "--approve-symbols",
            "ao,PK",
            "--supersede-spot8-symbols",
            "ao",
        ]
    )
    assert rc == 0
    subset_frame = pd.read_parquet(
        fresh["out"] / "approved_project_basis.parquet"
    )
    assert set(subset_frame["symbol"]) == {"PK", "ao"}
    subset_audit = load_json(fresh["out"] / "approved_audit.json")
    assert subset_audit["approved_symbols"] == ["PK", "ao"]
    assert subset_audit["supersede_spot8_symbols"] == ["ao"]
    assert subset_audit["rows"] == 8
    assert isinstance(subset_audit["parquet_sha256"], str)
    assert len(subset_audit["parquet_sha256"]) == 64
    assert not (fresh["out"] / "quotes.csv").exists()

    # --no-write must skip writing approved artifacts as well, and honor --cache-dir.
    dry = build_env(tmp_path / "no_write_approved")
    alt_cache = tmp_path / "external_cache"
    alt_cache.mkdir()
    for item in dry["cache"].iterdir():
        (alt_cache / item.name).write_bytes(item.read_bytes())
        item.unlink()
    rc = ths.main(
        [
            "--root",
            str(dry["root"]),
            "--cache-dir",
            str(alt_cache),
            "--no-write",
            "--build-approved-basis",
            "--approve-symbols",
            "PK",
        ]
    )
    assert rc == 0
    assert not (dry["out"] / "approved_project_basis.parquet").exists()
    assert not (dry["out"] / "approved_audit.json").exists()
    assert not (dry["out"] / "references.csv").exists()
