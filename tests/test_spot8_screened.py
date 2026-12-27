"""Focused offline tests for scripts/spot8_screened.py (Step R5)."""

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

import spot8_screened as ss  # noqa: E402


@pytest.fixture()
def isolated(monkeypatch):
    """Temporary local tree inside the owned scratch directory (no network)."""
    base = PROJECT_ROOT / "logs" / "team-spot8-1227" / "screened" / "_pytest_tmp"
    tmp = base / uuid.uuid4().hex
    tmp.mkdir(parents=True, exist_ok=True)
    raw_root = tmp / "data" / "raw" / "rolling" / "spot8"
    monkeypatch.setattr(ss, "PROJECT_ROOT", tmp)
    monkeypatch.setattr(ss, "RAW_ROOT", raw_root)
    monkeypatch.setattr(ss, "FARMS_DIR", raw_root / "farms")
    monkeypatch.setattr(ss, "COASTAL_DIR", raw_root / "coastal")
    monkeypatch.setattr(ss, "UNIFIED_DIR", raw_root / "unified")
    monkeypatch.setattr(ss, "OUT_DIR", raw_root / "screened")
    monkeypatch.setattr(ss, "PK_CACHE_DIR", raw_root / "screened" / "cache" / "pk")
    monkeypatch.setattr(ss, "PKMORE_RAW", raw_root / "screened" / "pkmore.txt")
    monkeypatch.setattr(
        ss, "PKMORE_LOG", tmp / "logs" / "team-spot8-1227" / "pkmore.txt"
    )
    monkeypatch.setattr(ss, "QUOTES_PATH", raw_root / "screened" / "quotes.csv")
    monkeypatch.setattr(
        ss, "REFERENCES_PATH", raw_root / "screened" / "references.csv"
    )
    monkeypatch.setattr(ss, "METADATA_PATH", raw_root / "screened" / "raw_metadata.json")
    monkeypatch.setattr(ss, "AUDIT_PATH", raw_root / "screened" / "audit.json")
    for directory in (ss.FARMS_DIR, ss.COASTAL_DIR, ss.UNIFIED_DIR,
                      ss.OUT_DIR, ss.PK_CACHE_DIR):
        directory.mkdir(parents=True, exist_ok=True)
    write_csv(ss.FARMS_DIR / "quotes.csv", [], ss.QUOTE_FIELDS)
    (ss.FARMS_DIR / "raw_metadata.json").write_text(
        json.dumps({"quotes": []}, ensure_ascii=False), encoding="utf-8"
    )
    write_csv(ss.COASTAL_DIR / "quotes.csv", [], ss.QUOTE_FIELDS)
    write_csv(ss.UNIFIED_DIR / "quotes.csv", [], ss.QUOTE_FIELDS)
    try:
        yield ss
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_farms(mod, quote_rows: list[dict], meta_rows: list[dict]) -> None:
    write_csv(mod.FARMS_DIR / "quotes.csv", quote_rows, ss.QUOTE_FIELDS)
    (mod.FARMS_DIR / "raw_metadata.json").write_text(
        json.dumps({"quotes": meta_rows}, ensure_ascii=False), encoding="utf-8"
    )


def write_cache(mod, relative: str, html: str) -> Path:
    target = mod.PROJECT_ROOT / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(html, encoding="utf-8")
    return target


def farm_row(symbol: str, trade_date: str, price: str, url: str,
             evidence: str, published_at: str, grade: str = "一级") -> dict:
    return {
        "symbol": symbol, "trade_date": trade_date, "spot_price": price,
        "unit": "CNY/t", "published_at": published_at, "source": "市场资讯",
        "url": url, "grade": grade, "location": "河北崔尔庄",
        "tax": "未注明", "evidence": evidence,
    }


def farm_meta(symbol: str, trade_date: str, url: str, raw_text: str,
              title: str = "") -> dict:
    return {
        "symbol": symbol, "trade_date": trade_date, "url": url,
        "raw_text": raw_text, "article_title": title,
        "article_source": "市场资讯", "low": "0", "high": "0",
        "midpoint": "0", "is_range": False,
    }


def by_symbol(rows: list[dict], symbol: str) -> list[dict]:
    return [r for r in rows if r.get("symbol") == symbol]


def test_cj_filter_exact_phrase_huatai_stale_and_mixed(isolated):
    mod = isolated
    huatai = "data/raw/rolling/spot8/farms/cache/CJ/huatai.html"
    other = "data/raw/rolling/spot8/farms/cache/CJ/other.html"
    write_cache(mod, huatai, "<html>来源：华泰期货 作者：华泰期货</html>")
    write_cache(mod, other, "<html>来源：银河期货</html>")
    ok_url = "https://finance.sina.com.cn/ok.shtml"
    stale_url = "https://finance.sina.com.cn/stale.shtml"
    other_url = "https://finance.sina.com.cn/other.shtml"
    mixed_url = "https://finance.sina.com.cn/mixed.shtml"
    rows = [
        farm_row("CJ", "2025-04-18", "8300", ok_url, huatai,
                 "2025-04-18 16:01:00"),
        farm_row("CJ", "2025-04-19", "8400", stale_url, huatai,
                 "2025-04-19 10:00:00"),
        farm_row("CJ", "2025-04-20", "8500", other_url, other,
                 "2025-04-20 10:00:00"),
        farm_row("CJ", "2024-10-30", "10150", mixed_url, huatai,
                 "2024-10-30 15:36:00", grade="一级（期货二级）"),
    ]
    metas = [
        farm_meta(
            "CJ", "2025-04-18", ok_url,
            "期货方面，昨日收盘红枣2509合约9480元/吨。现货方面，"
            "河北一级灰枣现货价格8.30元/公斤，较前一日变动+0.00元/公斤。",
            "华泰期货：红枣日报",
        ),
        farm_meta(
            "CJ", "2025-04-19", stale_url,
            "现货方面，昨日河北一级灰枣现货价格8.40元/公斤。",
        ),
        farm_meta(
            "CJ", "2025-04-20", other_url,
            "现货方面，河北一级灰枣现货价格8.50元/公斤。",
        ),
        farm_meta(
            "CJ", "2024-10-30", mixed_url,
            "河北崔尔庄红枣交易市场价格以稳为主。一级（期货二级）"
            "价格9.8-10.5元/公斤。",
        ),
    ]
    write_farms(mod, rows, metas)
    result = mod.build_result()
    quotes = by_symbol(result["quotes"], "CJ")
    assert len(quotes) == 1
    row = quotes[0]
    assert row["trade_date"] == "2025-04-18"
    assert row["spot_price"] == "8300"
    assert row["source"] == ss.CJ_SOURCE
    assert row["location"] == "河北"
    assert "未注明采价时刻" in row["grade"]
    assert "可能引用前一日" in row["grade"]
    assert row["evidence"] == huatai
    reasons = " | ".join(r["reason"] for r in by_symbol(result["references"], "CJ"))
    assert "stale" in reasons
    assert "not attributed to 华泰期货" in reasons
    assert "mixed market grade" in reasons
    meta = by_symbol(result["quote_meta"], "CJ")[0]
    assert meta["low"] == "8300" and meta["high"] == "8300"
    assert meta["proof"]["cached_html"] == huatai


def test_pk_exact_price_rejects_stale_other_benchmark_and_dedups(isolated):
    mod = isolated
    farms_cache = "data/raw/rolling/spot8/farms/cache/PK/farm.html"
    write_cache(mod, farms_cache, "<html>（来源：银河期货）</html>")
    farm_url = "https://finance.sina.com.cn/farm.shtml"
    write_farms(
        mod,
        [farm_row("PK", "2026-12-01", "7761", farm_url, farms_cache,
                  "2026-12-01 14:34:00", grade=ss.PK_GRADE)],
        [farm_meta(
            "PK", "2026-12-01", farm_url,
            "2.全国期货交割标准一级油料米均价7761元/吨、山东均价7686元/吨。",
        )],
    )
    urls = [
        "https://goodsfu.10jqka.com.cn/20261102/c681348687.shtml",
        "https://news.10jqka.com.cn/20261102/c681348687.shtml",
        "https://news.10jqka.com.cn/20261103/c681999999.shtml",
        "https://news.10jqka.com.cn/20261023/c681010678.shtml",
    ]
    mod.PKMORE_RAW.write_text("\n".join(urls) + "\n", encoding="utf-8")
    (mod.PK_CACHE_DIR / "c681348687.html").write_text(
        "<html><title>【黑色/农早评1102】</title><body>"
        "2026-11-02 13:12:27 来源：银河期货 作者：银河期货 "
        "2.全国期货交割标准一级油料米均价7591元/吨、山东均价7539元/吨。</body></html>",
        encoding="utf-8",
    )
    (mod.PK_CACHE_DIR / "c681999999.html").write_text(
        "<html><title>早评1103</title><body>"
        "2026-11-03 09:30:00 来源：银河期货 "
        "现货方面昨日全国期货交割标准一级油料米均价7600元/吨。</body></html>",
        encoding="utf-8",
    )
    (mod.PK_CACHE_DIR / "c681010678.html").write_text(
        "<html><title>早评1023</title><body>"
        "2026-10-23 10:21:42 来源：银河期货 "
        "2.全国油厂一级油料米均价7575元/吨、稳定。</body></html>",
        encoding="utf-8",
    )
    result = mod.build_result()
    pk = by_symbol(result["quotes"], "PK")
    assert [(r["trade_date"], r["spot_price"]) for r in pk] == [
        ("2026-11-02", "7591"), ("2026-12-01", "7761"),
    ]
    assert all(r["source"] == ss.PK_SOURCE for r in pk)
    assert all(r["grade"] == ss.PK_GRADE for r in pk)
    assert len({(r["symbol"], r["trade_date"]) for r in pk}) == 2
    pk_meta = by_symbol(result["quote_meta"], "PK")
    assert all(m["low"] == m["high"] for m in pk_meta)
    assert any("cached_html_sha256" in m["proof"] for m in pk_meta)
    reasons = " | ".join(r["reason"] for r in by_symbol(result["references"], "PK"))
    assert "explicit stale spot wording" in reasons
    assert "other benchmark/grades" in reasons
    seed_info = result["metadata"]["pk_seed_urls"]
    assert seed_info["input_urls"] == 4
    assert seed_info["unique_article_ids"] == 3
    assert len(seed_info["duplicate_urls"]) == 1
    assert result["metadata"]["sources"]["pk_seed_list"] == (
        "data/raw/rolling/spot8/screened/pkmore.txt"
    )


def test_nr_exact_match_coastal_priority_and_overlap_record(isolated):
    mod = isolated
    coastal_row = {
        "symbol": "nr", "trade_date": "2026-01-01", "spot_price": "13000",
        "unit": "CNY/t", "published_at": "2026-01-01 16:00:00",
        "source": "coastal源",
        "url": "https://coastal.test/1",
        "grade": "STR20（泰国20号胶）青岛市场库内现货 人民币参考价",
        "location": "山东青岛（保税库内现货）",
        "tax": "保税库内（未清关）",
        "evidence": "data/raw/rolling/spot8/coastal/cache/nr/1.html",
    }
    write_csv(mod.COASTAL_DIR / "quotes.csv", [
        coastal_row,
        {**coastal_row, "symbol": "lu", "trade_date": "2026-01-02"},
    ], ss.QUOTE_FIELDS)
    unified_rows = [
        {
            **coastal_row,
            "symbol": "nr", "trade_date": "2026-01-01", "spot_price": "13200",
            "published_at": "2026-01-01 16:07:00",
            "source": "unified源", "url": "https://unified.test/1",
            "grade": "泰国天然橡胶STR20", "location": "青岛保税区",
            "tax": "原文未标注税率/税别",
            "evidence": "data/raw/rolling/spot8/unified/evidence/u1.json",
        },
        {
            **coastal_row,
            "symbol": "nr", "trade_date": "2026-01-02", "spot_price": "14000",
            "published_at": "2026-01-02 16:08:00",
            "source": "unified源", "url": "https://unified.test/2",
            "grade": "泰国天然橡胶STR20", "location": "青岛保税区",
            "tax": "原文未标注税率/税别",
            "evidence": "data/raw/rolling/spot8/unified/evidence/u2.json",
        },
        {
            **coastal_row,
            "symbol": "nr", "trade_date": "2026-01-03", "spot_price": "14100",
            "published_at": "2026-01-03 16:00:00",
            "source": "unified源", "url": "https://unified.test/3",
            "grade": "混合橡胶", "location": "青岛保税区",
            "tax": "原文未标注税率/税别",
            "evidence": "data/raw/rolling/spot8/unified/evidence/u3.json",
        },
        {
            **coastal_row,
            "symbol": "ao", "trade_date": "2026-01-04", "spot_price": "2600",
            "published_at": "2026-01-04 16:00:00",
        },
    ]
    for rel, payload in (
        ("data/raw/rolling/spot8/unified/evidence/u1.json",
         {"symbol": "nr", "trade_date": "2026-01-01", "parsed": {"spot_price": 13200}}),
        ("data/raw/rolling/spot8/unified/evidence/u2.json",
         {"symbol": "nr", "trade_date": "2026-01-02", "parsed": {"spot_price": 14000}}),
    ):
        p = mod.PROJECT_ROOT / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(payload), encoding="utf-8")
    write_csv(mod.UNIFIED_DIR / "quotes.csv", unified_rows, ss.QUOTE_FIELDS)
    result = mod.build_result()
    nr = by_symbol(result["quotes"], "nr")
    assert [(r["trade_date"], r["spot_price"]) for r in nr] == [
        ("2026-01-01", "13000"), ("2026-01-02", "14000"),
    ]
    assert nr[0]["source"] == "coastal源"
    assert nr[1]["source"] == "unified源"
    assert nr[1]["evidence"].endswith("u2.json")
    assert by_symbol(result["quotes"], "lu") == []
    assert by_symbol(result["quotes"], "ao") == []
    overlaps = result["metadata"]["nr_overlaps"]
    assert len(overlaps) == 1
    assert overlaps[0]["trade_date"] == "2026-01-01"
    assert overlaps[0]["difference_other_minus_kept"] == "200"
    assert overlaps[0]["kept_origin"] == "coastal_nr"
    meta = by_symbol(result["quote_meta"], "nr")
    assert meta[0]["source_metadata"][0] == "data/raw/rolling/spot8/coastal/quotes.csv"
    assert "data/raw/rolling/spot8/unified/evidence/u2.json" in meta[1]["source_metadata"]
    reasons = " | ".join(r["reason"] for r in by_symbol(result["references"], "nr"))
    assert "lacks STR20" in reasons


def test_real_screened_output_integration():
    result = ss.build_result()
    quotes = result["quotes"]
    counts = {s: len(by_symbol(quotes, s)) for s in ("CJ", "PK", "nr")}
    assert counts == {"CJ": 54, "PK": 8, "nr": 35}
    assert len(quotes) == 97
    assert len({(r["symbol"], r["trade_date"]) for r in quotes}) == len(quotes)
    assert not any(r["symbol"] in {"lu", "ao", "AP", "b", "sc"} for r in quotes)

    cj = by_symbol(quotes, "CJ")
    assert {r["trade_date"] for r in cj} >= {"2025-04-18", "2026-12-22"}
    assert "2024-10-30" not in {r["trade_date"] for r in cj}
    for row in cj:
        assert row["source"] == ss.CJ_SOURCE
        assert row["location"] == "河北"
        assert "未注明采价时刻" in row["grade"]
        assert "可能引用前一日" in row["grade"]
        assert row["evidence"].startswith("data/raw/rolling/spot8/farms/")
        assert (PROJECT_ROOT / row["evidence"]).exists()

    pk = by_symbol(quotes, "PK")
    assert [(r["trade_date"], r["spot_price"]) for r in pk] == [
        ("2026-11-02", "7591"),
        ("2026-11-11", "7647"),
        ("2026-11-16", "7661"),
        ("2026-11-17", "7729"),
        ("2026-11-24", "7758"),
        ("2026-12-01", "7761"),
        ("2026-12-16", "7761"),
        ("2026-12-22", "7769"),
    ]
    assert all(r["unit"] == "CNY/t" for r in quotes)
    assert all(r["published_at"][11:16] <= "18:00" for r in quotes)
    assert all((PROJECT_ROOT / r["evidence"]).exists() for r in quotes)

    nr = by_symbol(quotes, "nr")
    assert nr[0]["trade_date"] == "2025-08-19"
    assert nr[-2]["trade_date"] == "2026-12-24"
    assert nr[-1]["trade_date"] == "2026-12-25"
    assert nr[-1]["spot_price"] == "17488"
    assert nr[-1]["evidence"].endswith("em_wenhua_2026-12-25_nr.json")
    assert nr[-1]["source"].startswith("东方财富期货")

    # Persisted CSV must match the rerunnable builder output.
    with (PROJECT_ROOT / "data/raw/rolling/spot8/screened/quotes.csv").open(
            encoding="utf-8", newline="") as fh:
        persisted = list(csv.DictReader(fh))
    assert persisted == [{k: row[k] for k in ss.QUOTE_FIELDS} for row in quotes]

    meta = result["metadata"]
    assert meta["pk_seed_urls"]["input_urls"] == 11
    assert meta["pk_seed_urls"]["unique_article_ids"] == 9
    assert len(meta["pk_seed_urls"]["duplicate_urls"]) == 2
    assert meta["nr_overlaps"] == []
    ref_overlaps = {o["trade_date"]: o for o in meta["nr_reference_overlaps"]}
    assert set(ref_overlaps) == {"2026-06-11", "2026-06-18"}
    assert ref_overlaps["2026-06-11"]["difference_other_minus_kept"] == "-132"
    assert ref_overlaps["2026-06-18"]["difference_other_minus_kept"] == "-131"
    assert result["audit"]["checks"]["cj_2024_10_30_excluded"] is True
    assert result["audit"]["checks"]["only_allowed_symbols"] is True
    pk_meta = by_symbol(result["quote_meta"], "PK")
    assert all({"low", "high", "proof"} <= set(m) for m in pk_meta)
    nr_meta = by_symbol(result["quote_meta"], "nr")
    assert any(m["origin"] == "unified_nr" for m in nr_meta)
    assert any(m["origin"] == "coastal_nr" for m in nr_meta)
