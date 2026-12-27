"""Focused tests for scripts/spot8_rubber.py (suffix rubber, nr)."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import scripts.spot8_rubber as rb  # noqa: E402


def _nr_html(month: int, day: int, publish: str, price: int) -> str:
    return f"""<!DOCTYPE html>
<html>
<head>
  <title>[天然橡胶]：{month}月{day}日（下午）山东青岛市场20号胶天然橡胶价格行情-我的钢铁网</title>
  <meta name="detailTit" content="[天然橡胶]：{month}月{day}日（下午）山东青岛市场20号胶天然橡胶价格行情" />
  <meta name="publish" content="published at {publish} from unknown" />
</head>
<body>
  <h2 class="page-article-title">[天然橡胶]：{month}月{day}日（下午）山东青岛市场20号胶天然橡胶价格行情</h2>
  <div class="page-article-info">
    <span class='source'>{publish[:16]}</span>
    <span class='time'>来源：隆众资讯</span>
  </div>
  <div id="text">
    <table>
      <tr>
        <th>市场类型</th><th>胶种类型</th><th>价格类型</th>
        <th>{month} 月{day}日</th><th>{month} 月{day - 1}日</th><th>涨跌</th><th>单位</th>
        <th>人民币参考价</th><th>单位</th>
      </tr>
      <tr>
        <td>青岛市场</td><td>STR20 （泰国20号胶）</td><td>库内现货</td>
        <td>2000</td><td>1990</td><td>10</td><td>美元/吨</td><td>{price}</td><td>元/吨</td>
      </tr>
    </table>
    <p>注：人民币参考价=美元兑人民币汇率（7.0）×美元价格，价格取整，仅供参考。</p>
  </div>
</body>
</html>
"""


def _page(idx: int, html: str) -> dict:
    return {
        "seed_index": idx,
        "url": f"https://nenghua.m.mysteel.com/a/test{idx}.html",
        "cache_path": "",
        "cache_rel": f"data/raw/rolling/spot8/rubber/cache/rubber_{idx:03d}.html",
        "html": html,
        "fetch_error": "",
        "http_status": 200,
        "sha256": "",
    }


def test_load_seeds_dedup_and_comments() -> None:
    base = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "rubber"
    base.mkdir(parents=True, exist_ok=True)
    a = base / "_test_seed_a.txt"
    b = base / "_test_seed_b.txt"
    try:
        a.write_text("# comment\nhttps://x/1\nhttps://x/2\n", encoding="utf-8")
        b.write_text("https://x/2\nhttps://x/3\n", encoding="utf-8")
        assert rb.load_seeds([a, b]) == ["https://x/1", "https://x/2", "https://x/3"]
    finally:
        a.unlink(missing_ok=True)
        b.unlink(missing_ok=True)


def test_evaluate_pages_filters_prior_calendar_and_dedups() -> None:
    pages = [
        _page(0, _nr_html(2, 25, "2026-02-25 16:27:00", 14349)),
        _page(1, _nr_html(2, 13, "2026-02-13 16:20:00", 13741)),
        _page(2, _nr_html(2, 25, "2026-02-25 16:20:00", 14349)),
        _page(3, _nr_html(2, 25, "2026-02-25 16:40:00", 14350)),
        _page(4, _nr_html(2, 26, "2026-02-26 16:30:00", 14400)),
        _page(5, _nr_html(2, 26, "2026-02-26 16:30:00", 14410)),
        _page(6, _nr_html(2, 27, "2026-02-27 18:30:00", 14500)),
        _page(7, _nr_html(3, 1, "2026-03-01 16:30:00", 14600)),
    ]
    prior = {"2026-02-13"}
    trading = {"2026-02-25", "2026-02-26", "2026-02-27"}
    accepted, references, entries, _ = rb.evaluate_pages(pages, prior, trading)

    assert [e["trade_date"] for e in accepted] == ["2026-02-25"]
    chosen = accepted[0]
    assert chosen["spot_price"] == 14350
    assert chosen["published_at"] == "2026-02-25 16:40:00"

    ref_status = {(r["trade_date"], r["status"]) for r in references}
    assert ("2026-02-13", "excluded_prior_approved_date") in ref_status
    assert ("2026-02-25", "superseded_earlier_publication_reference_only") in ref_status
    assert ("2026-02-26", "conflicting_same_date_reference_only") in ref_status
    assert ("2026-02-27", "publish_after_1800") in ref_status
    assert ("2026-03-01", "excluded_not_trading_day") in ref_status
    assert len(entries) == 5  # pre-18 valid-parser candidates that passed date filters


def test_quote_row_matches_plan_schema_and_grade() -> None:
    pages = [_page(0, _nr_html(2, 25, "2026-02-25 16:27:00", 14349))]
    accepted, _, _, _ = rb.evaluate_pages(pages, set(), {"2026-02-25"})
    row = rb.quote_row(accepted[0])
    assert list(row.keys()) == rb.QUOTE_COLUMNS
    assert row["symbol"] == "nr"
    assert row["unit"] == "CNY/t"
    assert row["spot_price"] == "14349"
    assert "STR20" in row["grade"] and "库内现货" in row["grade"]
    assert "青岛" in row["location"] and "保税" in row["location"]
    assert row["evidence"].startswith("data/raw/rolling/spot8/rubber/cache/")


def test_cache_index_is_checked_against_manifest_url() -> None:
    old_rel = "data/raw/rolling/spot8/rubber/cache/rubber_000.html"
    maps = {"by_url": {"https://a": old_rel}, "by_index": {"0": "https://a"}}
    reserved = {PROJECT_ROOT / old_rel}
    assert rb.cache_path_for(1, "https://a", maps, reserved) == PROJECT_ROOT / old_rel
    moved = rb.cache_path_for(0, "https://b", maps, reserved)
    assert moved != PROJECT_ROOT / old_rel
    assert moved.name != "rubber_000.html"


def test_own_accepted_evidence_survives_rerun(monkeypatch) -> None:
    path = rb.OUT_DIR / "_test_accepted_rows.csv"
    path.write_text(
        "symbol,trade_date,url,evidence\n"
        "nr,2026-01-05,https://own,data/raw/rolling/spot8/rubber/cache/rubber_000.html\n"
        "nr,2025-01-06,https://other,data/raw/rolling/spot8/farms/cache/nr/x.html\n",
        encoding="utf-8",
    )
    try:
        monkeypatch.setattr(rb, "PRIOR_ACCEPTED", path)
        assert rb.load_prior_dates() == {"2025-01-06"}
    finally:
        path.unlink(missing_ok=True)
