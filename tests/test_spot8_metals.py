"""Focused unit tests for scripts/spot8_metals.py."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import spot8_metals as sm  # noqa: E402


POBO_VALID_HTML = """<!DOCTYPE html><html><body>
<div class="nm_main"><div class="nm_content"><div class="nm_content_all">
  <div class="nm_content_all_title">12月25日进口大豆港口分销价持平</div>
  <div class="nm_content_all_time">发布时间：2026年12月25日16:27</div>
  <div class="nm_content_all_nr">
    <p>单位：元/吨 &nbsp;&nbsp;</p>
    <figure class="table"><table>
      <tbody>
        <tr><td>省份及地区</td><td>价格类型</td><td>涨跌</td><td>2026/12/25</td><td>2026/12/24</td></tr>
        <tr><td>天津天津港</td><td>交货价格</td><td>-</td><td>4400</td><td>4400</td></tr>
        <tr><td>山东日照港</td><td>交货价格</td><td>-</td><td>4400</td><td>4400</td></tr>
        <tr><td>广东黄埔港</td><td>交货价格</td><td>-</td><td>4400</td><td>4400</td></tr>
      </tbody>
    </table></figure>
    <p>（国家粮食和物资储备数据中心）</p>
  </div>
</div></div></div>
</body></html>
"""


def _pobo_with(pub: str, title: str = "12月25日进口大豆港口分销价持平", price: str = "4400") -> str:
    h = POBO_VALID_HTML
    h = h.replace("发布时间：2026年12月25日16:27", f"发布时间：{pub}")
    h = h.replace("12月25日进口大豆港口分销价持平", title)
    h = h.replace(">4400<", f">{price}<")
    return h


def test_pobo_valid_article_uses_tianjin_and_time_lock() -> None:
    parsed = sm.parse_pobo_article(POBO_VALID_HTML)
    assert parsed["ok"] is True
    obs = parsed["observation"]
    assert obs["symbol"] == "b"
    assert obs["trade_date"] == "2026-12-25"
    assert obs["spot_price"] == 4400.0
    assert obs["published_at"] == "2026-12-25 16:27:00"
    assert obs["location"] == "天津港"
    assert obs["unit"] == "CNY/t"
    assert "转基因" not in obs["grade"]
    assert obs["tax"].startswith("未注明")
    assert parsed["source_org"] == "国家粮食和物资储备数据中心"


def test_benchmarks_do_not_assume_unstated_tax_grade_or_origin() -> None:
    for sym in ("ao", "b"):
        bm = sm.BENCHMARKS[sym]
        assert bm["tax"].startswith("未注明")
        assert "转基因" not in bm["grade"]
        assert "巴西" not in bm["grade"]


def test_pobo_rejects_next_day_publication() -> None:
    parsed = sm.parse_pobo_article(_pobo_with("2026年12月26日09:10"))
    assert parsed["ok"] is False
    assert parsed["reason"] == "publication_not_on_trade_date"


def test_pobo_rejects_after_1800() -> None:
    parsed = sm.parse_pobo_article(_pobo_with("2026年12月25日18:00"))
    assert parsed["ok"] is True  # 18:00:00 itself is at cutoff
    parsed2 = sm.parse_pobo_article(_pobo_with("2026年12月25日18:01"))
    assert parsed2["ok"] is False
    assert parsed2["reason"] == "published_after_1800"
    assert parsed2["price"] == 4400.0


def test_pobo_rejects_mislabeled_soybean_oil_price() -> None:
    parsed = sm.parse_pobo_article(_pobo_with("2026年12月25日16:23", price="9910"))
    assert parsed["ok"] is False
    assert parsed["reason"] == "price_out_of_plausible_soybean_range"


CHINAGRAIN_TABLE_HTML = """<!DOCTYPE html><html><head><title>测试</title></head>
<body><div class="content">
<h1>2021年4月16日进口大豆港口分销价上涨</h1>
<div>2021-04-16 15:10:34</div>
<div>单位：元/吨</div>
<pre>
省份        价格类型       涨跌    4月16日    4月15日
辽宁大连港    交货价格     +100      4150      4020
天津天津港    交货价格     +100      4150      4050
山东日照港    交货价格     +100      4130      4030
</pre>
<div>（国家粮油信息中心）</div>
</div></body></html>
"""


def test_chinagrain_table_article_extracts_tianjin_and_time_lock() -> None:
    parsed = sm.parse_chinagrain_article(CHINAGRAIN_TABLE_HTML, "http://example/x.shtml")
    assert parsed["ok"] is True
    assert parsed["spot_price"] == 4150.0
    assert parsed["trade_date"] == "2021-04-16"
    assert parsed["published_at"] == "2021-04-16 15:10:34"
    assert parsed["observation"]["location"] == "天津港"


def test_chinagrain_inline_article_extracts_tianjin() -> None:
    html = """<html><body>
    <h1>2017年8月21日进口大豆港口分销价持平</h1>
    <div>2017-08-21 15:37:01</div>
    <p>8月21日进口大豆港口分销价持平；其中，广东黄埔港3250元/吨，山东青岛港3250元/吨，天津港3260元/吨，大连港3280元/吨。（博易大师）</p>
    </body></html>"""
    parsed = sm.parse_chinagrain_article(html, "http://example/y.shtml")
    assert parsed["ok"] is True
    assert parsed["spot_price"] == 3260.0
    assert parsed["trade_date"] == "2017-08-21"


def test_chinagrain_rejects_after_cutoff() -> None:
    html = CHINAGRAIN_TABLE_HTML.replace("2021-04-16 15:10:34", "2021-04-16 18:01:00")
    parsed = sm.parse_chinagrain_article(html, "http://example/z.shtml")
    assert parsed["ok"] is False
    assert parsed["reason"] == "published_after_1800"


def test_smm_item_accepts_shanxi_index_before_cutoff() -> None:
    item = {
        "newsId": "abc",
        "pubDate": 1797235387,  # 2026-12-14 16:03:07 Shanghai
        "title": "12月14日<em>氧</em>化铝现货<em>指数</em>涨跌互现",
        "profile": (
            "氧化铝现货：12月14日SMM氧化铝指数报2635.88元/吨；"
            "SMM山东氧化铝指数报2624.85元/吨；SMM河南氧化铝指数报2652.60元/吨；"
            "<em>SMM</em><em>山</em><em>西</em><em>氧</em><em>化</em><em>铝</em>"
            "<em>指</em><em>数</em>报2656.56元/吨。"
        ),
        "_cache_file": "data/raw/rolling/spot8/metals/cache/ao/search_p001.html",
    }
    parsed = sm.parse_smm_ao_item(item)
    assert parsed["ok"] is True
    assert parsed["price"] == 2656.56
    assert parsed["trade_date"] == "2026-12-14"
    assert parsed["published_at"] == "2026-12-14 16:03:07"
    assert parsed["observation"]["location"] == "山西"


def test_smm_item_rejects_after_1800() -> None:
    item = {
        "newsId": "def",
        "pubDate": 1798193687,  # 2026-12-25 18:14:47 Shanghai
        "title": "12月25日氧化铝现货指数全线上涨",
        "profile": "12月25日SMM山西氧化铝指数报2659.75元/吨。",
        "_cache_file": "data/raw/rolling/spot8/metals/cache/ao/search_p001.html",
    }
    parsed = sm.parse_smm_ao_item(item)
    assert parsed["ok"] is False
    assert parsed["reason"] == "published_after_1800"
    assert parsed["price"] == 2659.75


def test_smm_item_rejects_title_year_mismatch() -> None:
    item = {
        "newsId": "ghi",
        "pubDate": 1780369860,  # 2026-06-02 16:31:00 Shanghai
        "title": "截至2025年6月1日多地氧化铝指数环比下跌",
        "profile": "2026年6月2日SMM山西氧化铝指数报2730.00元/吨。",
        "_cache_file": "data/raw/rolling/spot8/metals/cache/ao/search_p001.html",
    }
    parsed = sm.parse_smm_ao_item(item)
    assert parsed["ok"] is False
    assert parsed["reason"] == "title_date_mismatch"


def test_dedupe_quotes_drops_same_day_conflicts() -> None:
    base = {
        "symbol": "ao",
        "trade_date": "2026-12-14",
        "unit": "CNY/t",
        "published_at": "2026-12-14 16:03:07",
        "source": "x",
        "url": "u",
        "grade": "g",
        "location": "山西",
        "tax": "含税",
        "evidence": "e",
    }
    rows = [
        {**base, "spot_price": 2656.56, "raw_title": "a"},
        {**base, "spot_price": 2656.56, "raw_title": "b"},
        {**base, "spot_price": 9999.0, "raw_title": "c"},
    ]
    ok, conflicts = sm.dedupe_quotes(rows[:2])
    assert len(ok) == 1 and not conflicts
    ok2, conflicts2 = sm.dedupe_quotes(rows)
    assert len(ok2) == 0
    assert len(conflicts2) == 3
    assert all(x["reason"] == "conflicting_same_day_values" for x in conflicts2)
