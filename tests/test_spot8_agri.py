"""Focused unit and data-integrity tests for Step A (agri: AP, CJ, PK)."""

from __future__ import annotations

import csv
import datetime as dt
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import spot8_agri as m  # noqa: E402


def test_unit_normalization() -> None:
    assert m.normalize_unit_to_cny_per_ton(7625, "元/吨") == (7625.0, "元/吨")
    assert m.normalize_unit_to_cny_per_ton(4.75, "元/公斤") == (4750.0, "元/公斤")
    assert m.normalize_unit_to_cny_per_ton(2.60, "元/斤") == (5200.0, "元/斤")
    assert m.normalize_unit_to_cny_per_ton(100.0, "USD/t") is None


def test_timelock_same_day_strict() -> None:
    td = dt.date(2026, 12, 25)
    assert m.is_timelocked_same_day(td, dt.datetime(2026, 12, 25, 8, 4, 0)) == (True, "ok")
    assert m.is_timelocked_same_day(td, dt.datetime(2026, 12, 25, 18, 0, 0)) == (True, "ok")
    assert m.is_timelocked_same_day(td, dt.datetime(2026, 12, 25, 18, 0, 1)) == (
        False,
        "publish_time_after_1800",
    )
    assert m.is_timelocked_same_day(td, dt.datetime(2026, 12, 26, 9, 30, 0)) == (
        False,
        "prior_day_quote_published_next_day",
    )
    assert m.is_timelocked_same_day(td, None) == (False, "missing_publish_timestamp")


def test_parse_pingguo7_qixia_grade_and_timelock() -> None:
    html = """
    <html><head><title>【中果网】2026年12月25日烟台栖霞苹果价格行情</title></head>
    <body>
    <div>2026-12-25 08:04</div>
    <div id="content">
      栖霞大柳家：
      纸袋晚富士80#：2.30-2.50元/斤（一二级片红）。
      纸袋晚富士80#以上：1.80-2.00元/斤（统货）。
      纸袋晚富士80#以上：2.00-2.20元/斤（片红一二级半）。
      栖霞市官道镇：
      纸袋晚富士80#以上：2.50-2.70元/斤（片红一二级）。
      纸袋晚富士80#以上：4.20-4.50元/斤（条纹一二级，客商货）。
      纸袋富士85#以上：3.10-3.30元/斤（一二级条纹）。
    </div></body></html>
    """
    res = m.parse_pingguo7_qixia_article(
        html, "https://www.pingguo7.cn/jg/show-htm-itemid-1.html", "data/raw/rolling/spot8/agri/cache/test.html"
    )
    assert res["status"] == "quote"
    row = res["row"]
    # Median of 2.40 (4800) and 2.60 (5200) = 5000.00 (excludes 统货, 一二级半, 客商货, 85#)
    assert row["spot_price"] == "5000.00"
    assert row["published_at"] == "2026-12-25 08:04:00"
    assert row["trade_date"] == "2026-12-25"

    # After 18:00 must downgrade to reference
    late_html = html.replace("08:04", "18:30")
    res_late = m.parse_pingguo7_qixia_article(late_html, "https://example.com", "ev.html")
    assert res_late["status"] == "reference"
    assert res_late["reason"] == "publish_time_after_1800"


def test_ap_only_preserves_existing_rows_and_skips_other_sources(monkeypatch) -> None:
    with _fixture_root() as root:
        monkeypatch.setattr(m, "OUT_DIR", root)
        monkeypatch.setattr(m, "CACHE_DIR", root / "cache")
        monkeypatch.setattr(m, "LOG_DIR", root / "logs")
        monkeypatch.setattr(
            m,
            "load_trading_dates",
            lambda: {"AP": {"2026-12-25"}, "CJ": set(), "PK": set()},
        )

        old_ap = {
            "symbol": "AP",
            "trade_date": "2026-12-24",
            "spot_price": "4999.00",
            "unit": "CNY/t",
            "published_at": "2026-12-24 08:04:00",
            "source": "pingguo7_qixia_daily",
            "url": "https://www.pingguo7.cn/jg/show-htm-itemid-0.html",
            "grade": "prior grade",
            "location": "山东烟台栖霞",
            "tax": "prior tax",
            "evidence": _fixture_evidence(root, "old_ap.html"),
        }
        old_pk = {
            "symbol": "PK",
            "trade_date": "2026-12-25",
            "spot_price": "7625.00",
            "unit": "CNY/t",
            "published_at": "2026-12-25 17:14:25",
            "source": "prior_pk_source",
            "url": "https://example.test/pk.html",
            "grade": "prior grade",
            "location": "prior location",
            "tax": "prior tax",
            "evidence": _fixture_evidence(root, "old_pk.html"),
        }
        _write_contract_rows(root / "quotes.csv", m.QUOTES_HEADERS, [old_ap, old_pk])
        _write_contract_rows(root / "references.csv", m.REFERENCES_HEADERS, [])

        cache = root / "cache" / "pingguo7"
        cache.mkdir(parents=True, exist_ok=True)
        (cache / "list_53_p0001.html").write_text(
            """
            <html><body><ul><li>
              2026-12-25 08:04
              <a href="/jg/show-htm-itemid-1.html">2026年12月25日烟台栖霞苹果价格行情</a>
            </li></ul></body></html>
            """,
            encoding="utf-8",
        )
        (cache / "qixia_2026-12-25_1.html").write_text(
            """
            <html><head><title>【中果网】2026年12月25日烟台栖霞苹果价格行情</title></head>
            <body><div>2026-12-25 08:04</div><div id="content">
              纸袋晚富士80#以上：2.40-2.60元/斤（片红一二级）。
            </div></body></html>
            """,
            encoding="utf-8",
        )

        audit = m.run_collection(
            parse_only=True,
            ap_only=True,
            ap_min_date="2024-01-01",
            ap_max_pages=1,
        )
        rows = _read_contract_csv(root / "quotes.csv", m.QUOTES_HEADERS)
        by_key = {(r["symbol"], r["trade_date"]): r for r in rows}
        assert by_key[("AP", "2026-12-24")] == old_ap
        assert by_key[("PK", "2026-12-25")] == old_pk
        assert by_key[("AP", "2026-12-25")]["spot_price"] == "5000.00"
        assert audit["quotes"]["AP"]["count"] == 2
        assert not any(
            k.startswith(("mysteel_", "quhe_", "xinfadi_"))
            for k in audit["exclusions"]
        )


def test_cli_ap_only_forwards_flag(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def fake_run_collection(**kwargs):
        captured.update(kwargs)
        return {}

    monkeypatch.setattr(m, "run_collection", fake_run_collection)
    monkeypatch.setattr(sys, "argv", ["spot8_agri.py", "--ap-only", "--parse-only"])
    assert m.main() == 0
    assert captured["ap_only"] is True
    assert captured["parse_only"] is True


def test_parse_mysteel_cj_and_pk_tables() -> None:
    cj_html = """
    <html><body><div>2025-09-10 16:35:05</div>
    <div id="text">
      表2 内地主要销区红枣市场价格 单位：元/公斤
      <table>
        <tr><th>地区</th><th>品种</th><th>规格</th><th>9月9日</th><th>9月10日</th><th>涨跌</th></tr>
        <tr><td>河北</td><td>灰枣</td><td>特级</td><td>10.39</td><td>10.37</td><td>-0.02</td></tr>
        <tr><td>一级</td><td>9.50</td><td>9.50</td><td>0.00</td></tr>
        <tr><td>河南</td><td>灰枣</td><td>一级</td><td>9.50</td><td>9.50</td><td>0.00</td></tr>
      </table>
    </div></body></html>
    """
    recs = m.parse_mysteel_article("CJ", cj_html, "https://ncp.mysteel.com/a/test.html", "ev.html")
    by_d = {r["row"]["trade_date"]: r for r in recs}
    assert by_d["2025-09-10"]["target"] == "quote"
    assert by_d["2025-09-10"]["row"]["spot_price"] == "9500.00"
    assert by_d["2025-09-09"]["target"] == "reference"
    assert by_d["2025-09-09"]["reason"] == "prior_day_quote_published_next_day"

    pk_html = """
    <html><body><div>2026-12-25 17:14:25</div>
    <div id="text">
      表1 全国主要市场通货米均价统计（单位：元/吨）
      <table>
        <tr><th>地区</th><th>12月24日</th><th>12月25日</th><th>涨跌</th></tr>
        <tr><td>通货米均价</td><td>7633</td><td>7625</td><td>-8</td></tr>
      </table>
    </div></body></html>
    """
    pk_recs = m.parse_mysteel_article("PK", pk_html, "https://ncp.mysteel.com/a/pk.html", "ev.html")
    pk_by_d = {r["row"]["trade_date"]: r for r in pk_recs}
    assert pk_by_d["2026-12-25"]["target"] == "quote"
    assert pk_by_d["2026-12-25"]["row"]["spot_price"] == "7625.00"
    assert pk_by_d["2026-12-24"]["target"] == "reference"


def test_parse_quhe_prior_day_routed_to_reference() -> None:
    cj_html = """
    <html><body>
    <div class="article-content">
      发布时间：2026-12-25 11:01
      截至12月24日，河北销区市场一级成品理论毛利润折合1.00元/公斤。
      12月24日河北崔尔庄市场到货5车，河北特级成交价5.74元/公斤，一级成交价4.50元/公斤；广东如意坊一级成交价6.80元/公斤。
    </div></body></html>
    """
    recs = m.parse_quhe_article("CJ", cj_html, "https://www.quheqihuo.com/news/1.html", "ev.html")
    assert len(recs) == 1
    assert recs[0]["target"] == "reference"
    assert recs[0]["reason"] == "prior_day_quote_published_next_day"
    assert recs[0]["row"]["trade_date"] == "2026-12-24"
    assert recs[0]["row"]["spot_price"] == "4500.00"

    pk_html = """
    <html><body>
    <div class="article-content">
      发布时间：2026-12-15 13:43
      12月14日全国花生通货米均价7664元/吨，上涨4元/吨。
    </div></body></html>
    """
    pk_recs = m.parse_quhe_article("PK", pk_html, "https://www.quheqihuo.com/news/2.html", "ev.html")
    assert len(pk_recs) == 1
    assert pk_recs[0]["target"] == "reference"
    assert pk_recs[0]["reason"] == "prior_day_quote_published_next_day"
    assert pk_recs[0]["row"]["trade_date"] == "2026-12-14"
    assert pk_recs[0]["row"]["spot_price"] == "7664.00"


def _read_contract_csv(path: Path, expected_headers: list[str]) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == expected_headers
        return list(reader)


def _assert_contract(
    quotes_path: Path, refs_path: Path, *, root: Path
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """Validate the quotes/references files; an empty references file is valid."""
    assert quotes_path.exists(), "quotes.csv must exist"
    assert refs_path.exists(), "references.csv must exist"

    q_rows = _read_contract_csv(quotes_path, m.QUOTES_HEADERS)
    assert len(q_rows) > 0, "quotes.csv must contain verified rows"
    seen_keys: set[tuple[str, str]] = set()
    bounds = {"AP": (2500.0, 18000.0), "CJ": (3000.0, 20000.0), "PK": (5000.0, 16000.0)}

    for r in q_rows:
        sym = r["symbol"]
        assert sym in ("AP", "CJ", "PK")
        td = dt.date.fromisoformat(r["trade_date"])
        assert m.LISTING_DATES[sym] <= td <= m.MAX_TRADE_DATE
        key = (sym, r["trade_date"])
        assert key not in seen_keys, f"duplicate key {key}"
        seen_keys.add(key)

        price = float(r["spot_price"])
        lo, hi = bounds[sym]
        assert lo <= price <= hi, f"out-of-bounds {sym} {td}: {price}"
        assert r["unit"] == "CNY/t"

        pub_dt = dt.datetime.strptime(r["published_at"], "%Y-%m-%d %H:%M:%S")
        ok, reason = m.is_timelocked_same_day(td, pub_dt)
        assert ok, f"time-lock violation {key}: {r['published_at']} ({reason})"

        ev = root / r["evidence"]
        assert not Path(r["evidence"]).is_absolute()
        assert ev.exists(), f"missing evidence file {r['evidence']}"
        assert r["url"].startswith("http")
        assert r["grade"] and r["location"] and r["tax"] and r["source"]

    r_rows = _read_contract_csv(refs_path, m.REFERENCES_HEADERS)
    for r in r_rows:
        assert r["symbol"] in ("AP", "CJ", "PK")
        assert r["reason"], "every reference row must document its exclusion reason"
        ev = root / r["evidence"]
        assert ev.exists(), f"missing reference evidence {r['evidence']}"
    return q_rows, r_rows


def _write_contract_rows(
    path: Path, headers: list[str], rows: list[dict[str, str]]
) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)


def _fixture_evidence(root: Path, name: str) -> str:
    rel = Path("cache") / name
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("<html>fixture evidence</html>", encoding="utf-8")
    return rel.as_posix()


@contextmanager
def _fixture_root():
    m.OUT_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".contract_fixture_", dir=m.OUT_DIR
    ) as tmp_dir:
        yield Path(tmp_dir)


def test_contract_fixture_valid_and_excluded_rows() -> None:
    with _fixture_root() as root:
        quotes_path = root / "quotes.csv"
        refs_path = root / "references.csv"
        _write_contract_rows(
            quotes_path,
            m.QUOTES_HEADERS,
            [
                {
                    "symbol": "AP",
                    "trade_date": "2026-12-25",
                    "spot_price": "5000.00",
                    "unit": "CNY/t",
                    "published_at": "2026-12-25 08:04:00",
                    "source": "fixture_pingguo7",
                    "url": "https://example.test/quote/1.html",
                    "grade": "fixture grade",
                    "location": "fixture location",
                    "tax": "fixture tax",
                    "evidence": _fixture_evidence(root, "quote_1.html"),
                }
            ],
        )
        _write_contract_rows(
            refs_path,
            m.REFERENCES_HEADERS,
            [
                {
                    "symbol": "AP",
                    "trade_date": "2026-12-24",
                    "spot_price": "4800.00",
                    "unit": "CNY/t",
                    "raw_value": "2.40",
                    "raw_unit": "元/斤",
                    "published_at": "2026-12-25 08:04:00",
                    "source": "fixture_pingguo7",
                    "url": "https://example.test/ref/1.html",
                    "grade": "fixture grade",
                    "location": "fixture location",
                    "tax": "fixture tax",
                    "reason": "prior_day_quote_published_next_day",
                    "evidence": _fixture_evidence(root, "ref_1.html"),
                }
            ],
        )

        q_rows, r_rows = _assert_contract(quotes_path, refs_path, root=root)
        assert [r["trade_date"] for r in q_rows] == ["2026-12-25"]
        assert [r["trade_date"] for r in r_rows] == ["2026-12-24"]


def test_contract_fixture_empty_references_is_valid() -> None:
    with _fixture_root() as root:
        quotes_path = root / "quotes.csv"
        refs_path = root / "references.csv"
        _write_contract_rows(
            quotes_path,
            m.QUOTES_HEADERS,
            [
                {
                    "symbol": "PK",
                    "trade_date": "2026-12-25",
                    "spot_price": "7625.00",
                    "unit": "CNY/t",
                    "published_at": "2026-12-25 17:14:25",
                    "source": "fixture_mysteel",
                    "url": "https://example.test/quote/2.html",
                    "grade": "fixture grade",
                    "location": "fixture location",
                    "tax": "fixture tax",
                    "evidence": _fixture_evidence(root, "quote_2.html"),
                }
            ],
        )
        _write_contract_rows(refs_path, m.REFERENCES_HEADERS, [])

        q_rows, r_rows = _assert_contract(quotes_path, refs_path, root=root)
        assert len(q_rows) == 1
        assert r_rows == []


def test_contract_fixture_reference_requires_reason() -> None:
    with _fixture_root() as root:
        quotes_path = root / "quotes.csv"
        refs_path = root / "references.csv"
        _write_contract_rows(
            quotes_path,
            m.QUOTES_HEADERS,
            [
                {
                    "symbol": "AP",
                    "trade_date": "2026-12-25",
                    "spot_price": "5000.00",
                    "unit": "CNY/t",
                    "published_at": "2026-12-25 08:04:00",
                    "source": "fixture_pingguo7",
                    "url": "https://example.test/quote/1.html",
                    "grade": "fixture grade",
                    "location": "fixture location",
                    "tax": "fixture tax",
                    "evidence": _fixture_evidence(root, "quote_1.html"),
                }
            ],
        )
        _write_contract_rows(
            refs_path,
            m.REFERENCES_HEADERS,
            [
                {
                    "symbol": "AP",
                    "trade_date": "2026-12-24",
                    "spot_price": "4800.00",
                    "unit": "CNY/t",
                    "raw_value": "2.40",
                    "raw_unit": "元/斤",
                    "published_at": "2026-12-25 08:04:00",
                    "source": "fixture_pingguo7",
                    "url": "https://example.test/ref/1.html",
                    "grade": "fixture grade",
                    "location": "fixture location",
                    "tax": "fixture tax",
                    "reason": "",
                    "evidence": _fixture_evidence(root, "ref_1.html"),
                }
            ],
        )

        with pytest.raises(AssertionError, match="exclusion reason"):
            _assert_contract(quotes_path, refs_path, root=root)


def test_generated_quotes_and_references_contract() -> None:
    quotes_path = m.OUT_DIR / "quotes.csv"
    refs_path = m.OUT_DIR / "references.csv"
    # Real references.csv may legitimately contain only its header when no rows
    # were rejected; _assert_contract still checks all rows when present.
    _assert_contract(quotes_path, refs_path, root=PROJECT_ROOT)
