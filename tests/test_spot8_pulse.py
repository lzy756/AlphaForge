"""Focused offline tests for scripts/spot8_pulse.py (Step G)."""

from __future__ import annotations

import csv
from decimal import Decimal
from pathlib import Path

import pytest

from scripts import spot8_pulse as pulse

EVIDENCE = "config/spot8_seeds/pulse_b.txt"


def b_html(article_ts: str = "2026-01-15 15:45:26",
           update: str = "01-15 15:45", price: str = "4220") -> str:
    return f"""<html><head><title>【现货】1月15日进口大豆港口价格汇总</title></head>
    <body><span>{article_ts}</span>
    <p>1月15日，进口大豆港口价格如下（单位：元/吨；最新更新时间：{update}）：</p>
    <table><tr><th>品名</th><th>港口</th><th>港口分销价</th><th>涨跌</th></tr>
    <tr><td>进口大豆</td><td>广东港</td><td>4200</td><td>0</td></tr>
    <tr><td>进口大豆</td><td>日照港（600017）</td><td>{price}</td><td>0</td></tr>
    </table></body></html>"""


def cj_html(phrase: str, pub: str = "2026-12-22T10:03:51+08:00",
            source: str = "来源：华泰期货") -> str:
    return f"""<html><head><title>红枣早报_新浪财经</title>
    <meta property="bytedance:published_time" content="{pub}" /></head>
    <body><p>{source} 市场要闻与重要数据</p>
    <p>期货方面，昨日收盘红枣2705合约5310元/吨。{phrase}，较前一日变动+0.00元/公斤。</p>
    </body></html>"""


def test_parse_10jqka_bean_uses_rizhao_column() -> None:
    parsed = pulse.parse_10jqka_bean(
        b_html(price="4,220"), "https://news.10jqka.com.cn/20260115/c674039168.shtml"
    )
    assert parsed["price_value"] == Decimal("4220")
    assert parsed["header"] == ["品名", "港口", "港口分销价", "涨跌"]
    assert "日照港" in parsed["port_cell"]
    assert parsed["update_dt"].strftime("%Y-%m-%d %H:%M") == "2026-01-15 15:45"
    assert parsed["unit_declared"] is True


def test_b_uses_later_of_article_and_update_time() -> None:
    url = "https://news.10jqka.com.cn/20260115/c674039168.shtml"
    html = b_html(article_ts="2026-01-15 10:00:00", update="01-15 16:30")
    quote, ref, _ = pulse.evaluate_b(
        url, html, EVIDENCE, {"2026-01-15"}, set()
    )
    assert ref is None and quote is not None
    assert quote["published_at"] == "2026-01-15 16:30:00"
    assert quote["spot_price"] == "4220"
    assert quote["location"] == "日照港"


def test_b_rejects_after_18_and_mismatched_day() -> None:
    url = "https://news.10jqka.com.cn/20260115/c674039168.shtml"
    quote, ref, _ = pulse.evaluate_b(
        url, b_html(update="01-15 18:01"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "晚于18:00" in ref["reason"]

    quote, ref, _ = pulse.evaluate_b(
        url, b_html(update="01-16 10:00"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "不同日" in ref["reason"]

    quote, ref, _ = pulse.evaluate_b(
        url, b_html(), EVIDENCE, {"2026-01-16"}, set()
    )
    assert quote is None and "非real_returns交易日" in ref["reason"]


def test_parse_sina_cj_exact_phrase_and_conversion() -> None:
    html = cj_html("现货方面，河北一级灰枣现货价格4.50元/公斤")
    parsed = pulse.parse_sina_cj(
        html,
        "https://finance.sina.com.cn/money/future/fmnews/2026-12-22/doc-inkeypiy2629350.shtml",
    )
    assert parsed["match"] is True
    assert parsed["midpoint"] == Decimal("4500.00")
    assert parsed["published_at"] == "2026-12-22 10:03:51"


def test_parse_sina_cj_accepts_huatai_older_attribution_wording() -> None:
    html = cj_html("现货方面，据钢联数据，河北一级灰枣现货价格9.1元/公斤")
    parsed = pulse.parse_sina_cj(
        html,
        "https://finance.sina.com.cn/money/future/roll/2024-11-28/doc-incxqkku2869917.shtml",
    )
    assert parsed["match"] is True
    assert parsed["midpoint"] == Decimal("9100")


def test_cj_requires_exact_spot_price_and_yuan_per_kg() -> None:
    for phrase in (
        "现货方面，河北一级灰枣均价6.94元/公斤",
        "现货方面，河北一级灰枣现货价格7900元/吨",
    ):
        html = cj_html(phrase)
        quote, ref, _ = pulse.evaluate_cj(
            "https://finance.sina.com.cn/money/future/fmnews/2026-10-08/doc-iniunmii7690000.shtml",
            html, EVIDENCE, {"2026-10-08"}, set(), set(), set(),
        )
        assert quote is None and "未匹配" in ref["reason"]


def test_cj_rejects_after_18_duplicate_and_non_trading_day() -> None:
    url = "https://finance.sina.com.cn/money/future/fmnews/2026-12-22/doc-inkeypiy2629350.shtml"
    html = cj_html("现货方面，河北一级灰枣现货价格4.50元/公斤")
    quote, ref, _ = pulse.evaluate_cj(
        url, html, EVIDENCE, {"2026-12-22"}, set(), set(), set()
    )
    assert quote is not None and quote["spot_price"] == "4500"
    assert quote["grade"] == pulse.CJ_GRADE

    quote, ref, _ = pulse.evaluate_cj(
        url, cj_html("现货方面，河北一级灰枣现货价格4.50元/公斤",
                     pub="2026-12-22T18:00:01+08:00"),
        EVIDENCE, {"2026-12-22"}, set(), set(), set(),
    )
    assert quote is None and "晚于18:00" in ref["reason"]

    quote, ref, _ = pulse.evaluate_cj(
        url, html, EVIDENCE, {"2026-12-22"}, set(), {url}, set()
    )
    assert quote is None and "accepted_rows" in ref["reason"]

    quote, ref, _ = pulse.evaluate_cj(
        url, html, EVIDENCE, {"2026-12-23"}, set(), set(), set()
    )
    assert quote is None and "非real_returns交易日" in ref["reason"]


def test_output_files_schema_evidence_and_no_accepted_overlap() -> None:
    quotes_path = pulse.QUOTES_PATH
    refs_path = pulse.REFERENCES_PATH
    if not quotes_path.exists():
        pytest.skip("pulse collection not run yet")
    with quotes_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == pulse.QUOTE_FIELDS
        quotes = list(reader)
    with refs_path.open(encoding="utf-8", newline="") as fh:
        assert csv.DictReader(fh).fieldnames == pulse.REFERENCE_FIELDS
    assert quotes
    accepted_dates, accepted_cj_urls, accepted_all_urls = pulse.load_accepted()
    seen = set()
    for row in quotes:
        assert row["symbol"] in {"b", "CJ"}
        assert row["unit"] == "CNY/t"
        assert row["published_at"] <= row["trade_date"] + " 18:00:00"
        key = (row["symbol"], row["trade_date"])
        assert key not in accepted_dates
        assert key not in seen
        seen.add(key)
        assert row["url"] not in accepted_cj_urls
        assert row["url"] not in accepted_all_urls
        assert not Path(row["evidence"]).is_absolute()
        assert (pulse.PROJECT_ROOT / row["evidence"]).exists()
        assert float(row["spot_price"]) > 0


def test_own_accepted_evidence_is_kept_but_external_is_excluded(monkeypatch) -> None:
    path = pulse.OUT_DIR / "_test_accepted_rows.csv"
    path.write_text(
        "symbol,trade_date,url,evidence\n"
        "CJ,2026-06-04,https://own,data/raw/rolling/spot8/pulse/cache/cj/own.html\n"
        "b,2025-01-06,https://other,data/raw/rolling/spot8/farms/cache/b/x.html\n",
        encoding="utf-8",
    )
    try:
        monkeypatch.setattr(pulse, "ACCEPTED_PATH", path)
        dates, cj_urls, all_urls = pulse.load_accepted()
        assert ("CJ", "2026-06-04") not in dates
        assert "https://own" not in cj_urls
        assert ("b", "2025-01-06") in dates
        assert "https://other" in all_urls
    finally:
        path.unlink(missing_ok=True)
