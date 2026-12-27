"""Focused offline tests for scripts/spot8_farms.py (Step I farms)."""

from __future__ import annotations

import csv
import json
import shutil
import sys
import uuid
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import spot8_farms as sf  # noqa: E402


@pytest.fixture()
def isolated(monkeypatch):
    """Point the parser at a temporary seed/cache/output tree (no network)."""
    # pytest's default tmp_path is outside the workspace temp ACL in this
    # session, so keep the small temporary tree inside the owned scratch dir.
    base = PROJECT_ROOT / "logs" / "team-spot8-1227" / "farms" / "_pytest_tmp"
    tmp_path = base / uuid.uuid4().hex
    tmp_path.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(sf, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(sf, "SEED_DIR", tmp_path / "logs")
    monkeypatch.setattr(sf, "OUT_DIR", tmp_path / "data" / "raw" / "rolling" / "spot8" / "farms")
    monkeypatch.setattr(sf, "CACHE_DIR", sf.OUT_DIR / "cache")
    monkeypatch.setattr(sf, "QUOTES_PATH", sf.OUT_DIR / "quotes.csv")
    monkeypatch.setattr(sf, "REFERENCES_PATH", sf.OUT_DIR / "references.csv")
    monkeypatch.setattr(sf, "METADATA_PATH", sf.OUT_DIR / "raw_metadata.json")
    sf.SEED_DIR.mkdir(parents=True, exist_ok=True)
    for filename in sf.SEED_LISTS.values():
        (sf.SEED_DIR / filename).write_text("", encoding="utf-8")
    try:
        yield sf
    finally:
        shutil.rmtree(tmp_path, ignore_errors=True)


def add_article(mod, symbol: str, url: str, date_text: str,
                title: str, body: str) -> Path:
    seed_file = mod.SEED_DIR / mod.SEED_LISTS[symbol]
    with seed_file.open("a", encoding="utf-8") as fh:
        fh.write(url + "\n")
    seed = mod.Seed(symbol, url)
    target = mod.cache_path(seed)
    target.parent.mkdir(parents=True, exist_ok=True)
    html = (
        "<html><body>"
        f'<h1 class="second-title">{title}</h1>'
        '<div class="date-source">'
        f'<span class="date">{date_text}</span>'
        '<a class="ent-source">市场资讯</a>'
        "</div>"
        f'<div id="artibody"><p>{body}</p></div>'
        "</body></html>"
    )
    target.write_text(html, encoding="utf-8")
    return target


def by_symbol(result: dict, symbol: str, kind: str = "quotes") -> list[dict]:
    return [row for row in result[kind] if row["symbol"] == symbol]


def test_parse_article_extracts_metadata():
    html = (
        '<html><body><h1 class="second-title">测试标题</h1>'
        '<div class="date-source"><span class="date">2026年12月22日 10:02</span>'
        '<a class="ent-source">市场资讯</a></div>'
        '<div id="artibody"><p>正文 现货方面 山东栖霞 80#一二级晚富士价格2.60元/斤</p></div>'
        "</body></html>"
    )
    article = sf.parse_article(html)
    assert article is not None
    assert article["title"] == "测试标题"
    assert article["source"] == "市场资讯"
    assert article["published"].strftime("%Y-%m-%d %H:%M:%S") == "2026-12-22 10:02:00"
    assert "山东栖霞" in article["text"]


def test_ap_single_quote_conversion_and_raw_metadata(isolated):
    mod = isolated
    add_article(
        mod, "AP", "https://example.test/ap1.shtml",
        "2026年12月22日 10:02", "新季晚富士整体出库不快",
        "期货方面，昨日收盘苹果2701合约... 现货方面，山东栖霞80# 一二级晚富士"
        "价格2.60元/斤，较前一日变动+0.00元/斤，现货基差AP01-939。",
    )
    result = mod.build_from_archive()
    quotes = by_symbol(result, "AP")
    assert len(quotes) == 1
    row = quotes[0]
    assert row["trade_date"] == "2026-12-22"
    assert row["spot_price"] == "5200"
    assert row["unit"] == "CNY/t"
    assert row["published_at"] == "2026-12-22 10:02:00"
    assert row["grade"] == "80#一二级晚富士"
    assert row["location"] == "山东栖霞"
    assert row["evidence"] == "data/raw/rolling/spot8/farms/cache/AP/ap1.shtml.html"
    assert Path(mod.PROJECT_ROOT, row["evidence"]).exists()

    meta = result["quote_meta"]
    assert len(meta) == 1
    assert meta[0]["native_low"] == "2.6"
    assert meta[0]["native_high"] == "2.6"
    assert meta[0]["low"] == "5200"
    assert meta[0]["high"] == "5200"
    assert meta[0]["is_range"] is False
    assert "measurement_time_note" in meta[0]


def test_ap_range_midpoint_preserves_bounds(isolated):
    mod = isolated
    add_article(
        mod, "AP", "https://example.test/ap_range.shtml",
        "2026年12月14日 09:23", "销区走货压力仍存",
        "期货方面，截至12月11日... 现货方面，山东栖霞80#起步一二级晚富士"
        "价格为2.40-3.00元/斤，陕西洛川70#以上果农好统货成交价为2.80-3.00元/斤。",
    )
    result = mod.build_from_archive()
    quotes = by_symbol(result, "AP")
    assert len(quotes) == 1
    assert quotes[0]["spot_price"] == "5400"
    meta = result["quote_meta"][0]
    assert meta["is_range"] is True
    assert meta["native_low"] == "2.4"
    assert meta["native_high"] == "3"
    assert meta["low"] == "4800"
    assert meta["high"] == "6000"
    assert meta["midpoint"] == "5400"
    assert "2.40-3.00" in meta["raw_text"]


def test_cj_daily_quote_and_weekly_average_reference(isolated):
    mod = isolated
    add_article(
        mod, "CJ", "https://example.test/cj_daily.shtml",
        "2026年12月01日 10:10", "销区购销一般",
        "2701合约... 现货方面，河北一级灰枣现货价格5.60元/公斤，较前一日变动"
        "-0.10元/公斤，现货基差CJ01-395。",
    )
    add_article(
        mod, "CJ", "https://example.test/cj_week.shtml",
        "2026年10月19日 09:21", "需求端暂缺明显提振",
        "2701合约收盘... 据Mysteel数据，现货方面，河北一级灰枣均价6.65元/公斤，"
        "折合6650元/吨，较上周下降140元/吨。",
    )
    result = mod.build_from_archive()
    quotes = by_symbol(result, "CJ")
    refs = by_symbol(result, "CJ", "references")
    assert len(quotes) == 1
    assert quotes[0]["trade_date"] == "2026-12-01"
    assert quotes[0]["spot_price"] == "5600"
    assert len(refs) == 1
    assert refs[0]["trade_date"] == "2026-10-19"
    assert "weekly/monthly average" in refs[0]["reason"]
    assert refs[0]["raw_text"].find("均价6.65元/公斤") >= 0


def test_cj_preceding_day_detailed_quote_is_reference_with_bounds(isolated):
    mod = isolated
    add_article(
        mod, "CJ", "https://example.test/cj_report.shtml",
        "2026年12月22日 08:47", "红枣：低位修复待验证",
        "现货价格，河北崔尔庄市场和广东如意坊市场各等级均出现下调。"
        "截止12月21日，河北沧州现货价格：特级5.60-7.00元/公斤，"
        "一级4.00-5.50元/公斤，二级3.30-4.00元/公斤。",
    )
    result = mod.build_from_archive()
    assert by_symbol(result, "CJ") == []
    refs = by_symbol(result, "CJ", "references")
    assert len(refs) == 1
    assert refs[0]["trade_date"] == "2026-12-21"
    assert refs[0]["spot_price"] == "4750"
    assert "截止12月21日" in refs[0]["reason"]
    meta = result["reference_meta"][0]
    assert meta["native_low"] == "4"
    assert meta["native_high"] == "5.5"
    assert meta["low"] == "4000"
    assert meta["high"] == "5500"


def test_cj_2024_mapping_and_after_1800_cutoff(isolated):
    mod = isolated
    add_article(
        mod, "CJ", "https://example.test/cj_old_ok.shtml",
        "2024年10月30日 15:36", "红枣：新季枣尚未集中下树",
        "河北崔尔庄红枣交易市场价格以稳为主。超特（期货特级）价格12元/公斤，"
        "特级（期货一级）价格10.5-11元/公斤，一级（期货二级）价格9.8-10.5元/公斤，"
        "二级（期货三级）价格8.8-9.1元/公斤。",
    )
    add_article(
        mod, "CJ", "https://example.test/cj_late.shtml",
        "2024年11月27日 22:53", "红枣：新季收购价格松动",
        "河北崔尔庄红枣交易市场停车区供应较少成交清淡。新货特级（期货一级）"
        "价格在9.80-10.50元/公斤，一级（期货二级）价格8.8-9.8元/公斤。",
    )
    result = mod.build_from_archive()
    quotes = by_symbol(result, "CJ")
    refs = by_symbol(result, "CJ", "references")
    assert len(quotes) == 1
    assert quotes[0]["trade_date"] == "2024-10-30"
    assert quotes[0]["spot_price"] == "10150"
    assert len(refs) == 1
    assert refs[0]["trade_date"] == "2024-11-27"
    assert "18:00" in refs[0]["reason"]
    assert result["reference_meta"][0]["low"] == "8800"
    assert result["reference_meta"][0]["high"] == "9800"


def test_b_current_quote_vs_preceding_day_reference(isolated):
    mod = isolated
    add_article(
        mod, "b", "https://example.test/b_ok.shtml",
        "2026年10月29日 09:28", "豆一盘面短期缺乏强驱动",
        "进口大豆方面，天津、青岛港进口大豆净粮价4230元/吨，美湾、美西大豆"
        "盘面压榨毛利持续负值。",
    )
    add_article(
        mod, "b", "https://example.test/b_yesterday.shtml",
        "2026年11月04日 10:00", "市场缺少利好驱动",
        "报价持稳；昨日进口大豆竞价销售计划拍卖402372.994吨，成交均价4000.87元/吨，"
        "天津、青岛港进口大豆净粮报价4230元/吨。",
    )
    result = mod.build_from_archive()
    quotes = by_symbol(result, "b")
    refs = by_symbol(result, "b", "references")
    assert len(quotes) == 1
    assert quotes[0]["trade_date"] == "2026-10-29"
    assert quotes[0]["spot_price"] == "4230"
    assert len(refs) == 1
    assert refs[0]["trade_date"] == "2026-11-03"
    assert "昨日" in refs[0]["reason"]
    assert refs[0]["spot_price"] == "4230"


def test_pk_quote_and_no_futures_as_spot(isolated):
    mod = isolated
    add_article(
        mod, "PK", "https://example.test/pk.shtml",
        "2026年12月01日 14:34", "油厂有序收购新作花生",
        "2.全国期货交割标准一级油料米均价7761元/吨、山东均价7686元/吨，"
        "全国各油厂一级油料米合同报价6900-7800元/吨不等。",
    )
    add_article(
        mod, "AP", "https://example.test/ap_futures_only.shtml",
        "2026年12月22日 10:02", "只提期货",
        "期货方面，苹果2701合约收于5980元/吨，较前一日上涨30元/吨。",
    )
    result = mod.build_from_archive()
    pk_quotes = by_symbol(result, "PK")
    assert len(pk_quotes) == 1
    assert pk_quotes[0]["spot_price"] == "7761"
    assert pk_quotes[0]["trade_date"] == "2026-12-01"
    assert by_symbol(result, "AP") == []
    ap_refs = by_symbol(result, "AP", "references")
    assert len(ap_refs) == 1
    assert ap_refs[0]["spot_price"] == ""
    assert "no numerical exact-benchmark" in ap_refs[0]["reason"]


def test_write_outputs_headers_and_metadata(isolated):
    mod = isolated
    add_article(
        mod, "PK", "https://example.test/pk2.shtml",
        "2026年12月01日 14:34", "油厂有序收购新作花生",
        "2.全国期货交割标准一级油料米均价7761元/吨、山东均价7686元/吨。",
    )
    result = mod.build_from_archive()
    mod.write_outputs(result)
    assert mod.QUOTES_PATH.exists()
    assert mod.REFERENCES_PATH.exists()
    assert mod.METADATA_PATH.exists()
    with mod.QUOTES_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == sf.QUOTE_FIELDS
        rows = list(reader)
    assert rows[0]["symbol"] == "PK"
    with mod.REFERENCES_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == sf.REFERENCE_FIELDS
    payload = json.loads(mod.METADATA_PATH.read_text(encoding="utf-8"))
    assert payload["benchmarks"]["PK"]["unit"] == "CNY/t"
    assert len(payload["quotes"]) == 1


def test_real_archive_integration():
    """Offline integration check against the 104 cached seed articles."""
    result = sf.build_from_archive()
    quotes = result["quotes"]
    refs = result["references"]
    assert len(quotes) == 104
    assert len(refs) == 10
    assert len(result["quote_meta"]) == len(quotes)
    assert len(result["reference_meta"]) == len(refs)
    counts = {sym: len(by_symbol(result, sym)) for sym in sf.SEED_LISTS}
    assert counts == {"AP": 47, "CJ": 55, "b": 1, "PK": 1}

    keys = [(r["symbol"], r["trade_date"]) for r in quotes]
    assert len(keys) == len(set(keys))
    for row in quotes:
        assert row["unit"] == "CNY/t"
        assert float(row["spot_price"]) > 0
        assert row["published_at"]
        assert row["published_at"][11:16] <= "18:00"
        ev = PROJECT_ROOT / row["evidence"]
        assert ev.exists()
        assert row["url"].startswith("https://finance.sina.com.cn/")

    ap = {(r["symbol"], r["trade_date"]): r for r in quotes}
    assert ap[("AP", "2026-12-22")]["spot_price"] == "5200"
    assert ap[("AP", "2026-12-14")]["spot_price"] == "5400"
    assert ap[("CJ", "2026-12-22")]["spot_price"] == "4500"
    assert ap[("b", "2026-10-29")]["spot_price"] == "4230"
    assert ap[("PK", "2026-12-01")]["spot_price"] == "7761"

    # Range bounds preserved in raw metadata for AP 2026-12-14.
    for meta in result["quote_meta"]:
        if meta["symbol"] == "AP" and meta["trade_date"] == "2026-12-14":
            assert meta["is_range"] is True
            assert meta["low"] == "4800" and meta["high"] == "6000"
            break
    else:
        pytest.fail("AP 2026-12-14 metadata not found")

    # Known exclusions stay in references, not quotes.
    quote_keys = set(keys)
    assert ("CJ", "2026-10-19") not in quote_keys
    assert ("CJ", "2026-10-08") not in quote_keys
    assert ("CJ", "2026-11-16") not in quote_keys
    assert ("b", "2026-11-04") not in quote_keys
    ref_dates = {(r["symbol"], r["trade_date"]) for r in refs}
    assert ("CJ", "2026-10-19") in ref_dates
    assert ("CJ", "2026-10-08") in ref_dates
    assert ("CJ", "2026-11-16") in ref_dates
    assert ("CJ", "2026-12-21") in ref_dates
    assert ("b", "2026-11-03") in ref_dates
