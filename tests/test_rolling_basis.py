"""Offline tests for scripts/build_rolling_basis.py."""

from __future__ import annotations

import gzip
import shutil
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT / "src", ROOT / "scripts"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import build_rolling_basis as basis  # noqa: E402
from alphaforge.config import get_research_symbols, load_universe  # noqa: E402
from alphaforge.data.schemas import (  # noqa: E402
    SPOT_BASIS_SCHEMA,
    enforce_schema,
)


@pytest.fixture
def work_dir() -> Path:
    base = ROOT / "data" / "raw" / "rolling" / "basis_built"
    base.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix=".test_tmp_", dir=str(base)))
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)


def _num(text: str) -> float:
    return float(str(text).replace(",", ""))


def _make_page(
    date_text: str,
    records: list[dict[str, object]],
    *,
    time_text: str = "16:30",
    unit_header: str = "元/吨",
    standard_note: bool = True,
    sh_note: bool = True,
    no_data: bool = False,
    with_table: bool = True,
) -> str:
    header = (
        f'<table><tr><td>生意社：商品现货与期货价格对比表 '
        f'https://www.100ppi.com {date_text} {time_text} 来源：生意社 '
        f"单位:{unit_header}</td></tr></table>"
    )
    if not with_table:
        return f"<html><body>{header}<p>broken page</p></body></html>"
    body_rows = [
        "<tr><td>商品</td><td>现货</td><td>最近合约</td><td>价格</td>"
        "<td>现期差1</td><td>主力合约</td><td>价格</td><td>现期差2</td></tr>"
    ]
    if no_data:
        body_rows.append("<tr><td>暂无数据</td></tr>")
    else:
        current_exchange = None
        for rec in records:
            exchange = str(rec["exchange"])
            if exchange != current_exchange:
                cn_ex = {
                    "SHFE": "上海期货交易所",
                    "CZCE": "郑州商品交易所",
                    "DCE": "大连商品交易所",
                    "GFEX": "广州期货交易所",
                    "INE": "上海国际能源交易中心",
                }[exchange]
                body_rows.append(f"<tr><td>{cn_ex}</td></tr>")
                current_exchange = exchange
            spot = rec["spot"]
            near = rec["near"]
            dom = rec["dom"]
            spot_v = _num(str(spot))
            near_v = _num(str(near))
            dom_v = _num(str(dom))
            diff1 = rec.get("diff1")
            diff2 = rec.get("diff2")
            if diff1 is None:
                diff1 = spot_v - near_v if near_v > 0 else ""
            if diff2 is None:
                diff2 = spot_v - dom_v if dom_v > 0 else ""
            body_rows.append(
                "<tr>"
                f"<td>{rec['label']}</td><td>{spot}</td>"
                f"<td>{rec['near_code']}</td><td>{near}</td>"
                f"<td>{diff1} 0.00%</td>"
                f"<td>{rec['dom_code']}</td><td>{dom}</td>"
                f"<td>{diff2} 0.00%</td>"
                "</tr>"
            )
    table = f'<table id="fdata">{"".join(body_rows)}</table>'
    notes = (
        "备注：现期差=现货价格-期货价格（这里的期货价格为结算价）"
        "黄金为元/克，白银为元/千克，玻璃现货为元/平方米，"
        "鸡蛋现货为元/公斤，鸡蛋期货为元/500千克，其余元/吨。"
        "烧碱现货价格是：32%液碱，烧碱期货价格是：100%纯烧碱（干吨，折百价）。"
    )
    if not standard_note:
        notes = notes.replace(
            "黄金为元/克，白银为元/千克，玻璃现货为元/平方米，"
            "鸡蛋现货为元/公斤，鸡蛋期货为元/500千克，其余元/吨。",
            "",
        )
    if not sh_note:
        notes = notes.replace(
            "烧碱现货价格是：32%液碱，烧碱期货价格是：100%纯烧碱（干吨，折百价）。",
            "",
        )
    return f"<html><body>{header}{table}<p>{notes}</p></body></html>"


def _record(
    exchange: str,
    label: str,
    spot: object,
    near_code: object,
    near: object,
    dom_code: object,
    dom: object,
    **extra: object,
) -> dict[str, object]:
    return {
        "exchange": exchange,
        "label": label,
        "spot": spot,
        "near_code": near_code,
        "near": near,
        "dom_code": dom_code,
        "dom": dom,
        **extra,
    }


def _old_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "trade_date": pd.Timestamp("2023-12-29"),
        "symbol": "cu",
        "raw_symbol": "铜",
        "spot_price": 70000.0,
        "near_contract": "cu2401",
        "near_price": 70100.0,
        "dom_contract": "cu2402",
        "dom_price": 70200.0,
        "near_basis": 100.0,
        "dom_basis": 200.0,
        "near_basis_rate": 70100.0 / 70000.0 - 1.0,
        "dom_basis_rate": 70200.0 / 70000.0 - 1.0,
        "available_at": pd.Timestamp("2023-12-29 18:00:00"),
        "source": basis.SPOT_SOURCE,
    }
    row.update(overrides)
    return row


def test_real_cached_old_page_and_sample_units() -> None:
    universe = load_universe()
    research = set(get_research_symbols(universe))
    old_page = ROOT / "data/raw/basis_supplement/raw_html/2023/day-2023-12-29.html.gz"
    if not old_page.is_file():
        pytest.skip("real old basis cache unavailable")
    content = gzip.decompress(old_page.read_bytes())
    parsed = basis.parse_basis_html(content, "2023-12-29", universe, research)
    assert parsed["status"] == "ok"
    assert parsed["page_date"] == "2023-12-29"
    assert parsed["page_publish_time"] == "2023-12-29 16:30"
    assert parsed["unit_note_sh"]
    by_symbol = {row["symbol"]: row for row in parsed["rows"]}
    assert {"SH", "PX", "ss", "a", "pb", "sn"}.issubset(by_symbol)
    assert by_symbol["SH"]["spot_price"] == pytest.approx(798.0 * 100.0 / 32.0)
    assert by_symbol["SH"]["dom_contract"] == "SH405"
    assert by_symbol["PX"]["dom_contract"] == "PX405"
    assert by_symbol["ss"]["dom_contract"] == "ss2402"
    assert by_symbol["pb"]["dom_contract"] == "pb2402"
    for row in parsed["rows"]:
        assert row["available_at"].hour == 18
        if pd.notna(row["dom_price"]):
            assert row["dom_basis"] == pytest.approx(
                row["dom_price"] - row["spot_price"]
            )
            assert row["dom_basis_rate"] == pytest.approx(
                row["dom_price"] / row["spot_price"] - 1.0
            )
    assert not parsed["unit_mismatches"]

    sample = ROOT / "data/raw/rolling/cache/basis/20261225.html"
    if not sample.is_file():
        pytest.skip("real new sample page unavailable")
    sample_parsed = basis.parse_basis_html(
        sample.read_bytes(), "2026-12-25", universe, research
    )
    assert sample_parsed["status"] == "ok"
    sample_rows = {row["symbol"]: row for row in sample_parsed["rows"]}
    assert {"PR", "PL", "bz", "ps", "SH"}.issubset(sample_rows)
    assert sample_rows["PR"]["dom_contract"] == "PR702"
    assert sample_rows["PR"]["spot_price"] == pytest.approx(8414.92)
    assert sample_rows["PL"]["dom_contract"] == "PL702"
    assert sample_rows["bz"]["dom_contract"] == "bz2702"
    assert sample_rows["ps"]["dom_contract"] == "ps2704"
    assert sample_rows["SH"]["spot_price"] == pytest.approx(598.0 * 100.0 / 32.0)
    assert not sample_parsed["unit_mismatches"]


def test_parser_rejects_bad_pages_and_masks_invalid_legs() -> None:
    universe = load_universe()
    research = set(get_research_symbols(universe))
    date_text = "2023年12月29日"

    valid = basis.parse_basis_html(
        _make_page(
            date_text,
            [
                _record("SHFE", "螺纹钢", "4100", "01", "4000", "2401", "4000"),
                _record("SHFE", "铜", "50000", "2401", "0", "2401", "0"),
                _record(
                    "CZCE",
                    "烧碱",
                    "598",
                    "2405",
                    "1503",
                    "2405",
                    "1503",
                    diff1="365",
                    diff2="365",
                ),
            ],
        ),
        "2023-12-29",
        universe,
        research,
    )
    assert valid["status"] == "ok"
    valid_rows = {row["symbol"]: row for row in valid["rows"]}
    # Truncated near contract: retain spot, mask only the invalid leg.
    assert valid_rows["rb"]["spot_price"] == pytest.approx(4100.0)
    assert pd.isna(valid_rows["rb"]["near_contract"])
    assert np.isnan(valid_rows["rb"]["near_price"])
    assert np.isnan(valid_rows["rb"]["near_basis"])
    assert valid_rows["rb"]["dom_contract"] == "rb2401"
    assert valid_rows["rb"]["dom_price"] == pytest.approx(4000.0)
    assert valid_rows["rb"]["dom_basis"] == pytest.approx(-100.0)
    # Zero quotes: legs masked without dropping the spot observation.
    assert valid_rows["cu"]["spot_price"] == pytest.approx(50000.0)
    assert np.isnan(valid_rows["cu"]["dom_price"])
    # SH dry-basis factor 100/32 and CZCE three-digit contract.
    assert valid_rows["SH"]["spot_price"] == pytest.approx(598.0 * 100.0 / 32.0)
    assert valid_rows["SH"]["dom_contract"] == "SH405"

    wrong_date = basis.parse_basis_html(
        _make_page("2023年12月28日", []), "2023-12-29", universe, research
    )
    assert wrong_date["status"] == "date_mismatch"
    no_table = basis.parse_basis_html(
        _make_page(date_text, [], with_table=False),
        "2023-12-29",
        universe,
        research,
    )
    assert no_table["status"] == "parse_error"
    blocked = basis.parse_basis_html(
        "<html><body>验证码</body></html>", "2023-12-29", universe, research
    )
    assert blocked["status"] == "blocked"
    bad_unit = basis.parse_basis_html(
        _make_page(date_text, [], unit_header="元/克"),
        "2023-12-29",
        universe,
        research,
    )
    assert bad_unit["status"] == "unit_header_invalid"
    no_note = basis.parse_basis_html(
        _make_page(date_text, [], standard_note=False),
        "2023-12-29",
        universe,
        research,
    )
    assert no_note["status"] == "unit_note_missing"

    ambiguous_sh = basis.parse_basis_html(
        _make_page(
            date_text,
            [
                _record("CZCE", "烧碱", "598", "2405", "1503", "2405", "1503",
                        diff1="365", diff2="365"),
                _record("SHFE", "铜", "50000", "2401", "49900", "2401", "49800"),
            ],
            sh_note=False,
        ),
        "2023-12-29",
        universe,
        research,
    )
    assert ambiguous_sh["status"] == "ok"
    symbols = {row["symbol"] for row in ambiguous_sh["rows"]}
    assert "SH" not in symbols
    assert any(
        m.get("reason") == "missing_sh_dry_basis_footnote"
        for m in ambiguous_sh["unit_mismatches"]
    )

    wrong_diff = basis.parse_basis_html(
        _make_page(
            date_text,
            [
                _record(
                    "SHFE", "锌", "21000", "2401", "20000", "2401", "20000",
                    diff1="0", diff2="1000",
                ),
                _record("SHFE", "铜", "50000", "2401", "49900", "2401", "49800"),
            ],
        ),
        "2023-12-29",
        universe,
        research,
    )
    assert {row["symbol"] for row in wrong_diff["rows"]} == {"cu"}
    assert len(wrong_diff["unit_mismatches"]) == 1
    assert wrong_diff["unit_mismatches"][0]["reason"] == "near_printed_diff_mismatch"


def test_build_spot_preserves_history_and_handles_cache(work_dir: Path) -> None:
    universe = load_universe()
    research_symbols = get_research_symbols(universe)
    old_path = work_dir / "old.parquet"
    old_rows = [
        _old_row(),
        _old_row(
            trade_date=pd.Timestamp("2023-12-28"),
            near_contract=None,
            near_price=np.nan,
            near_basis=np.nan,
            near_basis_rate=np.nan,
            available_at=pd.Timestamp("2023-12-28 18:00:00"),
        ),
    ]
    old_df = enforce_schema(pd.DataFrame(old_rows), SPOT_BASIS_SCHEMA)
    old_df.to_parquet(old_path, index=False)

    old_html_dir = work_dir / "old_html"
    (old_html_dir / "2023").mkdir(parents=True)
    old_content = _make_page(
        "2023年12月29日",
        [
            _record("SHFE", "铜", "70000", "2401", "70100", "2402", "70200"),
            _record("SHFE", "铅", "15000", "2401", "15100", "2402", "15200"),
        ],
    )
    (old_html_dir / "2023" / "day-2023-12-29.html.gz").write_bytes(
        gzip.compress(old_content.encode("utf-8"))
    )

    cache_dir = work_dir / "cache"
    cache_dir.mkdir()
    (cache_dir / "20240102.html").write_text(
        _make_page(
            "2024年01月02日",
            [
                _record(
                    "CZCE", "烧碱", "598", "2405", "1503", "2405", "1503",
                    diff1="365", diff2="365",
                ),
                _record("CZCE", "瓶片", "8414.92", "2405", "7958", "2405", "7714"),
            ],
        ),
        encoding="utf-8",
    )
    # Wrong page date despite matching filename date.
    (cache_dir / "20240103.html").write_text(
        _make_page("2024年01月04日", []), encoding="utf-8"
    )
    # No data table.
    (cache_dir / "20240104.html").write_text(
        _make_page("2024年01月04日", [], with_table=False), encoding="utf-8"
    )
    # Anti-bot page.
    (cache_dir / "20240105.html").write_text(
        "<html><body>访问过于频繁</body></html>", encoding="utf-8"
    )
    (cache_dir / "not_a_date.html").write_text("ignored", encoding="utf-8")

    old_calendar = pd.DatetimeIndex(
        [pd.Timestamp("2023-12-28"), pd.Timestamp("2023-12-29")]
    )
    rolling_calendar = pd.DatetimeIndex(
        [
            pd.Timestamp("2024-01-02"),
            pd.Timestamp("2024-01-03"),
            pd.Timestamp("2024-01-04"),
            pd.Timestamp("2024-01-05"),
        ]
    )
    evidence_path = work_dir / "page_evidence.jsonl"
    spot, audit = basis.build_spot_basis(
        old_parquet=old_path,
        old_html_dir=old_html_dir,
        cache_dir=cache_dir,
        old_calendar=old_calendar,
        rolling_calendar=rolling_calendar,
        universe=universe,
        research_symbols=research_symbols,
        target_end=pd.Timestamp("2024-01-05"),
        evidence_path=evidence_path,
    )
    assert list(spot.columns) == list(SPOT_BASIS_SCHEMA)
    for column, dtype in SPOT_BASIS_SCHEMA.items():
        assert str(spot[column].dtype) == dtype
    assert not spot.duplicated(["trade_date", "symbol"]).any()
    assert spot["available_at"].eq(spot["trade_date"] + pd.Timedelta(hours=18)).all()
    assert spot["source"].eq(basis.SPOT_SOURCE).all()
    # Preserved history rows are bit-for-bit equal.
    preserved = spot[spot["symbol"].eq("cu")].reset_index(drop=True)
    pd.testing.assert_frame_equal(
        preserved,
        old_df.sort_values(["trade_date", "symbol"]).reset_index(drop=True),
    )
    # New-symbol history from old raw pages.
    pb = spot[spot["symbol"].eq("pb")]
    assert len(pb) == 1
    assert pb.iloc[0]["dom_contract"] == "pb2402"
    assert pb.iloc[0]["dom_basis"] == pytest.approx(15200.0 - 15000.0)
    # Cache rows accepted and units/basis verified.
    sh = spot[spot["symbol"].eq("SH") & spot["trade_date"].eq(pd.Timestamp("2024-01-02"))]
    assert len(sh) == 1
    assert sh.iloc[0]["spot_price"] == pytest.approx(598.0 * 100.0 / 32.0)
    assert sh.iloc[0]["dom_basis_rate"] == pytest.approx(
        1503.0 / (598.0 * 100.0 / 32.0) - 1.0
    )
    assert (
        spot[spot["symbol"].eq("PR")]["dom_contract"].tolist() == ["PR405"]
    )
    assert audit["preserved_history"]["unchanged"] is True
    assert audit["preserved_history"]["rows"] == 2
    assert audit["new_symbol_history"]["rows"] == 1
    assert audit["cache"]["rows"] == 2
    rejected = {x["file"]: x["status"] for x in audit["cache"]["rejected_files"]}
    assert rejected == {
        "20240103.html": "date_mismatch",
        "20240104.html": "parse_error",
        "20240105.html": "blocked",
    }
    assert audit["cache"]["ignored_filenames"] == ["not_a_date.html"]
    assert audit["cache"]["missing_date_ranges"] == [["2024-01-03", "2024-01-05"]]
    assert evidence_path.is_file()
    assert len(evidence_path.read_text(encoding="utf-8").splitlines()) == 5


def test_build_project_basis_uses_local_contract_close_and_no_fill() -> None:
    universe = load_universe()
    research_symbols = get_research_symbols(universe)
    spot_rows = [
        _old_row(
            trade_date=pd.Timestamp("2015-01-05"),
            symbol="rb",
            raw_symbol="螺纹钢",
            spot_price=4000.0,
            near_contract=None,
            near_price=np.nan,
            dom_contract=None,
            dom_price=np.nan,
            near_basis=np.nan,
            dom_basis=np.nan,
            near_basis_rate=np.nan,
            dom_basis_rate=np.nan,
            available_at=pd.Timestamp("2015-01-05 18:00:00"),
        ),
        _old_row(
            trade_date=pd.Timestamp("2015-01-06"),
            symbol="rb",
            raw_symbol="螺纹钢",
            spot_price=4100.0,
            near_contract=None,
            near_price=np.nan,
            dom_contract=None,
            dom_price=np.nan,
            near_basis=np.nan,
            dom_basis=np.nan,
            near_basis_rate=np.nan,
            dom_basis_rate=np.nan,
            available_at=pd.Timestamp("2015-01-06 18:00:00"),
        ),
        _old_row(
            trade_date=pd.Timestamp("2015-01-07"),
            symbol="rb",
            raw_symbol="螺纹钢",
            spot_price=4200.0,
            near_contract=None,
            near_price=np.nan,
            dom_contract=None,
            dom_price=np.nan,
            near_basis=np.nan,
            dom_basis=np.nan,
            near_basis_rate=np.nan,
            dom_basis_rate=np.nan,
            available_at=pd.Timestamp("2015-01-07 18:00:00"),
        ),
        _old_row(
            trade_date=pd.Timestamp("2015-01-08"),
            symbol="rb",
            raw_symbol="螺纹钢",
            spot_price=4300.0,
            near_contract=None,
            near_price=np.nan,
            dom_contract=None,
            dom_price=np.nan,
            near_basis=np.nan,
            dom_basis=np.nan,
            near_basis_rate=np.nan,
            dom_basis_rate=np.nan,
            available_at=pd.Timestamp("2015-01-08 18:00:00"),
        ),
        _old_row(
            trade_date=pd.Timestamp("2015-01-05"),
            symbol="SH",
            raw_symbol="烧碱",
            spot_price=2500.0,
            near_contract=None,
            near_price=np.nan,
            dom_contract=None,
            dom_price=np.nan,
            near_basis=np.nan,
            dom_basis=np.nan,
            near_basis_rate=np.nan,
            dom_basis_rate=np.nan,
            available_at=pd.Timestamp("2015-01-05 18:00:00"),
        ),
    ]
    spot = enforce_schema(pd.DataFrame(spot_rows), SPOT_BASIS_SCHEMA)
    rr = pd.DataFrame(
        [
            {
                "trade_date": pd.Timestamp("2015-01-05"),
                "symbol": "rb",
                "dominant_contract": "SHFE.rb2401",
                "close_raw": 4050.0,
                "return_status": "warmup",
            },
            {
                "trade_date": pd.Timestamp("2015-01-06"),
                "symbol": "rb",
                "dominant_contract": "SHFE.rb2401",
                "close_raw": np.nan,
                "return_status": "missing_bar",
            },
            {
                "trade_date": pd.Timestamp("2015-01-07"),
                "symbol": "rb",
                "dominant_contract": "SHFE.rb2401",
                "close_raw": 4150.0,
                "return_status": "missing_old_leg",
            },
            {
                "trade_date": pd.Timestamp("2015-01-05"),
                "symbol": "SH",
                "dominant_contract": "CZCE.rb2401",
                "close_raw": np.nan,
                "return_status": "no_eligible_contract",
            },
        ]
    )
    project, audit = basis.build_project_basis(
        spot,
        rr,
        universe=universe,
        research_symbols=research_symbols,
        target_end=pd.Timestamp("2015-01-08"),
    )
    assert list(project.columns) == list(SPOT_BASIS_SCHEMA)
    assert project[["trade_date", "symbol"]].values.tolist() == [
        [pd.Timestamp("2015-01-05"), "rb"],
        [pd.Timestamp("2015-01-07"), "rb"],
    ]
    first = project.iloc[0]
    assert first["spot_price"] == pytest.approx(4000.0)
    assert first["dom_contract"] == "SHFE.rb2401"
    assert first["dom_price"] == pytest.approx(4050.0)
    assert first["dom_basis"] == pytest.approx(50.0)
    assert first["dom_basis_rate"] == pytest.approx(4050.0 / 4000.0 - 1.0)
    assert first["available_at"] == pd.Timestamp("2015-01-05 18:00:00")
    assert first["source"] == basis.PROJECT_BASIS_SOURCE
    assert project["near_contract"].isna().all()
    assert project["near_price"].isna().all()
    # 2015-01-06 invalid close, 2015-01-08 missing return, 2015-01-05 SH invalid
    # contract/close all remain absent (no filling).
    assert audit["rows"] == 2
    assert audit["excluded_rows"] == 3
    assert audit["excluded_by_reason"] == {
        "invalid_close_raw": 1,
        "invalid_dominant_contract+invalid_close_raw": 1,
        "missing_real_returns": 1,
    }
    assert audit["accepted_return_status"] == {
        "missing_old_leg": 1,
        "warmup": 1,
    }
    assert project["available_at"].eq(
        project["trade_date"] + pd.Timedelta(hours=18)
    ).all()


def test_synthetic_dry_naoh_units_and_supplier_basis_sign() -> None:
    universe = load_universe()
    research = set(get_research_symbols(universe))
    date_text = "2026年12月25日"
    record = _record(
        "CZCE",
        "烧碱",
        "598",
        "2605",
        "1491",
        "2605",
        "1491",
        diff1="377.75",
        diff2="377.75",
    )
    parsed = basis.parse_basis_html(
        _make_page(date_text, [record]), "2026-12-25", universe, research
    )
    assert parsed["status"] == "ok"
    assert not parsed["unit_mismatches"]
    row = {item["symbol"]: item for item in parsed["rows"]}["SH"]
    spot_price = 598.0 * 100.0 / 32.0
    assert spot_price == pytest.approx(1868.75)
    assert row["spot_price"] == pytest.approx(1868.75)
    assert row["dom_contract"] == "SH605"
    assert row["dom_price"] == pytest.approx(1491.0)
    # Supplier prints 现期差 = spot - futures, while stored basis is futures - spot.
    assert 1868.75 - 1491.0 == pytest.approx(377.75)
    assert row["dom_basis"] == pytest.approx(1491.0 - 1868.75)
    assert row["dom_basis"] == pytest.approx(-377.75)
    assert row["dom_basis_rate"] == pytest.approx(1491.0 / 1868.75 - 1.0)
    assert row["available_at"] == pd.Timestamp("2026-12-25 18:00:00")

    wrong_sign = _record(
        "CZCE",
        "烧碱",
        "598",
        "2605",
        "1491",
        "2605",
        "1491",
        diff1="-377.75",
        diff2="-377.75",
    )
    rejected = basis.parse_basis_html(
        _make_page(date_text, [wrong_sign]), "2026-12-25", universe, research
    )
    assert not rejected["rows"]
    assert [m["reason"] for m in rejected["unit_mismatches"]] == [
        "near_printed_diff_mismatch",
        "dom_printed_diff_mismatch",
    ]
