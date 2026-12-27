"""Focused tests for scripts/spot8_coastal.py (Step G coastal)."""

from __future__ import annotations

import csv
import datetime as dt
import json
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import spot8_coastal as sc  # noqa: E402


NR_MOBILE_HTML = """<!DOCTYPE html>
<html>
<head>
  <title>[天然橡胶]：1月20日（下午）山东青岛市场20号胶天然橡胶价格行情-我的钢铁网</title>
  <meta name="detailTit" content="[天然橡胶]：1月20日（下午）山东青岛市场20号胶天然橡胶价格行情" />
</head>
<body>
  <h2 class="page-article-title">[天然橡胶]：1月20日（下午）山东青岛市场20号胶天然橡胶价格行情</h2>
  <div class="page-article-info">
    <span class='source'>2026-01-20 16:19</span>
    <span class='time'>来源：隆众资讯</span>
  </div>
  <div id="text">
    <table>
      <tr>
        <th>市场类型</th><th>胶种类型</th><th>价格类型</th>
        <th>1 月20日</th><th>1 月19日</th><th>涨跌</th><th>单位</th>
        <th>人民币参考价</th><th>单位</th>
      </tr>
      <tr>
        <td>外盘市场</td><td>STR20 （泰国20号胶）</td><td>CIF 中国主港</td>
        <td>1895</td><td>1910</td><td>-15</td><td>美元/吨</td><td>13266</td><td>元/吨</td>
      </tr>
      <tr>
        <td>外盘市场</td><td>SMR20 （马来20号胶）</td><td>CIF 中国主港</td>
        <td>1885</td><td>1900</td><td>-15</td><td>美元/吨</td><td>13196</td><td>元/吨</td>
      </tr>
      <tr>
        <td>青岛市场</td><td>STR20 （泰国20号胶）</td><td>库内现货</td>
        <td>1880</td><td>1900</td><td>-20</td><td>美元/吨</td><td>13161</td><td>元/吨</td>
      </tr>
      <tr>
        <td>青岛市场</td><td>SMR20 （马来20号胶）</td><td>库内现货</td>
        <td>1875</td><td>1895</td><td>-20</td><td>美元/吨</td><td>13126</td><td>元/吨</td>
      </tr>
      <tr>
        <td>青岛市场</td><td>STR20 （泰国20号胶）</td><td>近月船货</td>
        <td>1875</td><td>1895</td><td>-20</td><td>美元/吨</td><td>13126</td><td>元/吨</td>
      </tr>
    </table>
    <p>注：人民币参考价=美元兑人民币汇率（7.0006）×美元价格，价格取整，仅供参考。</p>
  </div>
</body>
</html>
"""

NR_DESKTOP_REDUNDANT_ROWSPAN_HTML = """<!DOCTYPE html>
<html>
<head>
  <title>[天然橡胶]：1月8日（下午）山东青岛市场20号胶天然橡胶价格行情-我的钢铁网</title>
  <meta name="publish" content="published at 2026-01-08 16:02:01 from unknown" />
</head>
<body>
  <h1 class="content-title">[天然橡胶]：1月8日（下午）山东青岛市场20号胶天然橡胶价格行情</h1>
  <span class="content-info-text publish-time">2026-01-08 16:02</span>
  <span class="article-source">来源：隆众资讯</span>
  <div class="content-text">
    <table>
      <tr>
        <td>市场名称</td><td>规格</td><td>价格类型</td>
        <td>1 月8日</td><td>1 月7日</td><td>涨跌</td><td>单位</td>
        <td>人民币参考价</td><td>单位</td>
      </tr>
      <tr>
        <td>外盘市场</td><td>STR20 （泰国20号胶）</td><td>CIF 中国主港</td>
        <td>1940</td><td>1940</td><td>0</td><td>美元/吨</td><td>13618</td><td>元/吨</td>
      </tr>
      <tr>
        <td>SMR20 （马来20号胶）</td>
        <td>1930</td><td>1930</td><td>0</td><td>美元/吨</td><td>13548</td><td>元/吨</td>
      </tr>
      <tr>
        <td>青岛市场</td><td>STR20 （泰国20号胶）</td><td>库内现货</td>
        <td>1920</td><td>1930</td><td>-10</td><td>美元/吨</td><td>13478</td><td>元/吨</td>
      </tr>
      <tr>
        <td>SMR20 （马来20号胶）</td>
        <td>1915</td><td>1925</td><td>-10</td><td>美元/吨</td><td>13443</td><td>元/吨</td>
      </tr>
    </table>
    <p>注：人民币参考价=美元兑人民币汇率（7.0197）×美元价格，价格取整，仅供参考。</p>
  </div>
</body>
</html>
"""

NR_TRUNCATED_HTML = """<!DOCTYPE html>
<html>
<head><title>[天然橡胶]：12月25日（下午）山东青岛市场20号胶天然橡胶价格行情-我的钢铁网</title></head>
<body>
  <h2 class="page-article-title">[天然橡胶]：12月25日（下午）山东青岛市场20号胶天然橡胶价格行情</h2>
  <span class="page-article-info-time">2026-12-25 16:20</span>
  <span class="page-article-info-source">来源：隆众资讯</span>
  <div id="article-content-login">
    20号胶市场报盘价格统计市场名称规格价格类型12月25日12月24日涨跌单位人民币参考价单位
    国际市场STR20（泰国20号胶）CIF中国主港265026500美元/吨17756元/吨
    青岛市场STR20（泰国20号胶）库内现货
  </div>
</body>
</html>
"""

LU_SINA_HTML = """<!DOCTYPE html>
<html>
<head><title>【价格指数】中国舟山·燃料油保税船供报价|舟山市_新浪财经_新浪网</title></head>
<body>
  <h1>【价格指数】中国舟山·燃料油保税船供报价</h1>
  <div>2026年03月26日 16:56</div>
  <div>市场资讯</div>
  <div>（来源：浙江国际大宗商品交易中心）</div>
  <p>1 2026/3/26 中国舟山燃料油保税船供卖方报价</p>
  <p>【低硫】：中国舟山低硫燃料油保税船供卖方报价较LU2605结算参考价升贴水+1,302元/吨，低硫卖方报价为6,319元/吨。</p>
  <p>【高硫】：中国舟山高硫燃料油保税船供卖方报价较FU2605结算参考价升贴水+796元/吨，高硫卖方报价为5,142元/吨。</p>
  <p>2 2026/3/26 中国舟山燃料油保税船供买方报价</p>
  <p>【低硫】：中国舟山低硫燃料油保税船供买方报价较LU2605结算参考价升贴水+476元/吨，低硫买方报价为5,493元/吨。</p>
  <p>【高硫】：中国舟山高硫燃料油保税船供买方报价较FU2605结算参考价升贴水+79元/吨，高硫买方报价为4,425元/吨。</p>
</body>
</html>
"""


def test_parse_nr_mobile_uses_only_qingdao_str20_warehouse_spot() -> None:
    result = sc.parse_nr_page(
        NR_MOBILE_HTML,
        "https://nenghua.m.mysteel.com/a/26012016/FA9904B6E97EFC3A_abc.html",
        seed_index=12,
        cache_rel="data/raw/rolling/spot8/coastal/cache/nr/nr_012.html",
    )
    assert result["status"] == "ok"
    assert result["published_at"] == "2026-01-20 16:19:00"
    assert result["trade_date"] == "2026-01-20"
    assert result["spot_price"] == pytest.approx(13161.0)
    assert result["unit"] == "CNY/t"
    assert result["raw_usd_per_t"] == pytest.approx(1880.0)
    assert result["prev_usd_per_t"] == pytest.approx(1900.0)
    assert result["change_usd_per_t"] == pytest.approx(-20.0)
    assert result["fx_rate"] == pytest.approx(7.0006)
    assert "美元兑人民币汇率（7.0006）" in result["note"]
    assert "STR20" in result["grade"] and "库内现货" in result["grade"]
    assert "青岛" in result["location"]
    assert "保税库内" in result["tax"]
    # Target row must be the 青岛 STR20 库内现货 row, not CIF / SMR20 / 近月船货.
    assert result["target_row"]["price_type"] == "库内现货"
    assert result["target_row"]["grade_type"].startswith("STR20")
    assert result["target_row"]["market"] == "青岛市场"
    assert result["warnings"] == []
    # All nine table rows are preserved in raw structured rows, including CIF/SMR20.
    assert len(result["table"]["structured_rows"]) == 5
    price_types = {r["price_type"] for r in result["table"]["structured_rows"]}
    assert {"CIF 中国主港", "库内现货", "近月船货"} == price_types


def test_parse_nr_desktop_rowspan_header_variant_and_seconds() -> None:
    result = sc.parse_nr_page(
        NR_DESKTOP_REDUNDANT_ROWSPAN_HTML,
        "https://nenghua.mysteel.com/a/26010816/63E08FAF7DC5CC46.html",
        seed_index=0,
        cache_rel="data/raw/rolling/spot8/coastal/cache/nr/nr_000.html",
    )
    assert result["status"] == "ok"
    assert result["published_at"] == "2026-01-08 16:02:01"
    assert result["publish_precision"] == "second"
    assert result["spot_price"] == pytest.approx(13478.0)
    assert result["raw_usd_per_t"] == pytest.approx(1920.0)
    # Rowspan continuation row (SMR20 库内现货) is recovered with carried market/price type.
    smr = [
        r
        for r in result["table"]["structured_rows"]
        if r["grade_type"].startswith("SMR20") and r["price_type"] == "库内现货"
    ]
    assert len(smr) == 1
    assert smr[0]["market"] == "青岛市场"
    assert smr[0]["current_usd_per_t"] == pytest.approx(1915.0)
    assert smr[0]["rmb_reference_cny_per_t"] == pytest.approx(13443.0)


def test_parse_nr_time_lock_date_and_login_gate() -> None:
    late = NR_MOBILE_HTML.replace("2026-01-20 16:19", "2026-01-20 18:05")
    result = sc.parse_nr_page(late, "https://example.test/late")
    assert result["status"] == "publish_after_1800"
    assert result["spot_price"] == pytest.approx(13161.0)
    assert "18:00" in result["reason"]

    mismatch = NR_MOBILE_HTML.replace("1 月20日", "1 月19日")
    result = sc.parse_nr_page(mismatch, "https://example.test/mismatch")
    assert result["status"] == "table_header_publish_date_mismatch"
    # A date-invalid row is kept only as reference data with its parsed price.
    assert result["spot_price"] == pytest.approx(13161.0)

    truncated = sc.parse_nr_page(
        NR_TRUNCATED_HTML, "https://example.test/truncated"
    )
    assert truncated["status"] == "login_gated_truncated_preview"
    assert truncated["spot_price"] is None
    assert "login-gated" in truncated["reason"]
    assert truncated["published_at"] == "2026-12-25 16:20:00"


def test_parse_nr_missing_target_and_morning_schema() -> None:
    only_cif = NR_MOBILE_HTML.replace("库内现货", "近月船货")
    result = sc.parse_nr_page(only_cif, "https://example.test/no-target")
    assert result["status"] == "missing_target_row"
    assert result["spot_price"] is None

    morning = NR_MOBILE_HTML.replace(
        "1月20日（下午）", "1月7日（上午）"
    ).replace("2026-01-20 16:19", "2026-01-07 08:42")
    morning = morning.replace("库内现货", "近港").replace(
        "价格类型", "价格类型</th><th>是否交割品"
    )
    # The replaced header now has an extra cell while data rows do not; the parser
    # must not silently turn this into the standard 库内现货 benchmark.
    result = sc.parse_nr_page(morning, "https://example.test/morning")
    assert result["status"] in {
        "nonstandard_morning_or_intraday_schema",
        "missing_target_row",
    }
    assert result["spot_price"] is None


def test_parse_lu_uses_only_official_low_sulfur_seller_quote() -> None:
    result = sc.parse_lu_page(
        LU_SINA_HTML,
        "https://finance.sina.com.cn/wm/2026-03-26/doc-inhsicuu6090088.shtml",
        seed_index=1,
        cache_rel="data/raw/rolling/spot8/coastal/cache/lu/lu_001.html",
    )
    assert result["status"] == "ok"
    assert result["published_at"] == "2026-03-26 16:56:00"
    assert result["trade_date"] == "2026-03-26"
    assert result["spot_price"] == pytest.approx(6319.0)
    assert result["unit"] == "CNY/t"
    seller_low = result["seller_low"]
    assert seller_low["price_cny_per_t"] == pytest.approx(6319.0)
    assert seller_low["contract"] == "LU2605"
    assert seller_low["spread_signed_cny_per_t"] == 1302
    assert seller_low["spread_raw"] == "+1,302"
    # Not high-sulfur, not buyer bid, and not the spread itself.
    assert result["spot_price"] != pytest.approx(5142.0)
    assert result["spot_price"] != pytest.approx(5493.0)
    assert result["spot_price"] != pytest.approx(1302.0)
    assert "卖方报价" in result["grade"] and "ask" in result["grade"]
    assert "公式定价" in result["grade"]
    assert "induced derivative pricing" in result["pricing_note"]
    assert "升贴水+1,302元/吨" in result["pricing_note"]
    assert "保税" in result["tax"]
    components = {(c["sulfur"], c["side"]): c for c in result["components"]}
    assert set(components) == {
        ("低硫", "卖方"),
        ("高硫", "卖方"),
        ("低硫", "买方"),
        ("高硫", "买方"),
    }
    assert components[("高硫", "卖方")]["price_cny_per_t"] == pytest.approx(5142.0)
    assert components[("低硫", "买方")]["price_cny_per_t"] == pytest.approx(5493.0)
    assert components[("高硫", "买方")]["price_cny_per_t"] == pytest.approx(4425.0)


def test_parse_lu_time_lock_and_signs() -> None:
    late = LU_SINA_HTML.replace("2026年03月26日 16:56", "2026年03月26日 18:22")
    result = sc.parse_lu_page(late, "https://example.test/lu-late")
    assert result["status"] == "publish_after_1800"
    assert result["spot_price"] == pytest.approx(6319.0)
    assert "18:00" in result["reason"]

    negative = LU_SINA_HTML.replace("升贴水+1,302元/吨", "升贴水-25元/吨")
    result = sc.parse_lu_page(negative, "https://example.test/lu-neg")
    assert result["status"] == "ok"
    assert result["seller_low"]["spread_signed_cny_per_t"] == -25
    assert result["seller_low"]["spread_raw"] == "-25"
    # Price itself is explicitly given and is not recomputed from the spread.
    assert result["spot_price"] == pytest.approx(6319.0)

    not_exchange = LU_SINA_HTML.replace("浙江国际大宗商品交易中心", "某转载号")
    result = sc.parse_lu_page(not_exchange, "https://example.test/lu-source")
    assert result["status"] == "source_not_zj_exchange"
    assert result["spot_price"] is None


def _entry(
    symbol: str,
    trade_date: str,
    published_at: str,
    price: float,
    url: str,
    *,
    precision: str = "minute",
    seed_index: int = 0,
) -> dict:
    pub_dt = dt.datetime.strptime(published_at, "%Y-%m-%d %H:%M:%S")
    return {
        "symbol": symbol,
        "seed_index": seed_index,
        "trade_date": trade_date,
        "published_at": published_at,
        "publish_dt": pub_dt,
        "publish_precision": precision,
        "url": url,
        "cache_file": f"data/raw/rolling/spot8/coastal/cache/{symbol}/x.html",
        "source": "s",
        "grade": "g",
        "location": "l",
        "tax": "t",
        "spot_price": price,
        "unit": "CNY/t",
        "status": "ok",
        "reason": "",
    }


def test_select_quotes_latest_pre18_dedup_and_superseded() -> None:
    entries = [
        _entry(
            "nr",
            "2026-06-11",
            "2026-06-11 15:00:00",
            15600.0,
            "https://example.test/early",
            seed_index=1,
        ),
        _entry(
            "nr",
            "2026-06-11",
            "2026-06-11 16:30:00",
            15709.0,
            "https://nenghua.m.mysteel.com/a/mobile_abc.html",
            seed_index=2,
        ),
        _entry(
            "nr",
            "2026-06-11",
            "2026-06-11 16:30:04",
            15709.0,
            "https://nenghua.mysteel.com/a/desktop.html",
            precision="second",
            seed_index=3,
        ),
        _entry(
            "nr",
            "2026-06-11",
            "2026-06-11 14:00:00",
            15500.0,
            "https://example.test/even-earlier",
            seed_index=4,
        ),
    ]
    accepted, references, _ = sc.select_quotes_and_references(entries)
    assert len(accepted) == 1
    chosen = accepted[0]
    assert chosen["spot_price"] == pytest.approx(15709.0)
    assert chosen["published_at"] == "2026-06-11 16:30:04"
    assert "nenghua.mysteel.com/a/desktop" in chosen["url"]
    statuses = sorted(r["status"] for r in references)
    assert statuses == [
        "duplicate_same_date_reference_only",
        "superseded_earlier_publication_reference_only",
        "superseded_earlier_publication_reference_only",
    ]


def test_select_quotes_conflict_and_after1800_stay_reference_only() -> None:
    conflicting = [
        _entry(
            "nr",
            "2026-01-21",
            "2026-01-21 16:00:00",
            13000.0,
            "https://example.test/a",
        ),
        _entry(
            "nr",
            "2026-01-21",
            "2026-01-21 16:00:30",
            13050.0,
            "https://example.test/b",
        ),
    ]
    accepted, references, _ = sc.select_quotes_and_references(conflicting)
    assert accepted == []
    assert {r["status"] for r in references} == {
        "conflicting_same_date_reference_only"
    }
    assert {r["reference_price"] for r in references} == {13000.0, 13050.0}

    late = _entry(
        "lu",
        "2026-03-31",
        "2026-03-31 21:30:00",
        6151.0,
        "https://example.test/late",
    )
    late["status"] = "publish_after_1800"
    late["reason"] = "published after 18:00"
    accepted, references, _ = sc.select_quotes_and_references([late])
    assert accepted == []
    assert len(references) == 1
    assert references[0]["status"] == "publish_after_1800"
    assert references[0]["reference_price"] == pytest.approx(6151.0)


def test_quote_csv_exact_schema_and_payload() -> None:
    entry = _entry(
        "nr",
        "2026-01-20",
        "2026-01-20 16:19:00",
        13161.0,
        "https://nenghua.m.mysteel.com/a/26012016/FA9904B6E97EFC3A_abc.html",
    )
    row = sc._quote_row(entry)
    # The sandbox denies temp-dir access, so use the worker's own scratch folder.
    scratch = PROJECT_ROOT / "logs" / "team-spot8-1227" / "coastal" / "test_tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    path = scratch / "quotes.csv"
    try:
        sc.write_csv(path, sc.QUOTE_COLUMNS, [row])
        raw = path.read_text(encoding="utf-8").splitlines()
        assert raw[0] == (
            "symbol,trade_date,spot_price,unit,published_at,source,url,"
            "grade,location,tax,evidence"
        )
        with path.open(encoding="utf-8", newline="") as fh:
            parsed = list(csv.DictReader(fh))
        assert len(parsed) == 1
        assert parsed[0]["symbol"] == "nr"
        assert parsed[0]["trade_date"] == "2026-01-20"
        assert float(parsed[0]["spot_price"]) == pytest.approx(13161.0)
        assert parsed[0]["unit"] == "CNY/t"
        assert parsed[0]["published_at"] == "2026-01-20 16:19:00"
        assert parsed[0]["evidence"] == entry["cache_file"]
    finally:
        path.unlink(missing_ok=True)


def test_reference_row_keeps_reason_price_and_raw_provenance() -> None:
    entry = _entry(
        "lu",
        "2026-07-22",
        "2026-07-22 18:22:00",
        5500.0,
        "https://finance.sina.com.cn/wm/2026-07-22/doc-iniiunca8254517.shtml",
    )
    entry.update(
        {
            "status": "publish_after_1800",
            "reason": "published after 18:00",
            "title": "title",
            "seller_low": {
                "price_cny_per_t": 5500.0,
                "contract": "LU2609",
                "spread_signed_cny_per_t": 677,
                "spread_raw": "+677",
            },
            "pricing_note": "formula pricing; seller ask",
            "quote_date_text": "2026/7/22",
            "components": [],
        }
    )
    row = sc._entry_to_reference(entry, "publish_after_1800", "after 18")
    assert row["reference_price"] == pytest.approx(5500.0)
    assert row["status"] == "publish_after_1800"
    assert row["evidence"] == entry["cache_file"]
    raw = json.loads(row["raw_fields"])
    assert raw["seller_low"]["spread_signed_cny_per_t"] == 677
    assert "formula pricing" in raw["pricing_note"]
