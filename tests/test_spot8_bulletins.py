"""Focused tests for Step H curated bulletin collection."""

from __future__ import annotations

import csv
import datetime as dt
import json
import shutil
import sys
import uuid
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import spot8_bulletins as sb  # noqa: E402

SH_TZ = dt.timezone(dt.timedelta(hours=8))


@pytest.fixture
def workdir():
    """Writable scratch under this worker's own owned scratch directory."""
    base = ROOT / "logs" / "team-spot8-1227" / "bulletins" / "test_tmp"
    base.mkdir(parents=True, exist_ok=True)
    path = base / uuid.uuid4().hex
    path.mkdir()
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)


def _mysteel_html(
    title: str,
    content: str,
    *,
    published_at: str = "2026-12-23 17:30:00",
    visible_at: str | None = "2026-12-23 17:30",
    meta_publish: str | None = None,
    include_jsonld: bool = True,
    mode: str = "body",
) -> bytes:
    meta = meta_publish if meta_publish is not None else f"published at {published_at} from unknown"
    meta_tag = f'<meta name="publish" content="{meta}" />' if meta else ""
    visible_tag = (
        f'<span class="content-info-text publish-time">{visible_at}</span>'
        if visible_at
        else ""
    )
    ld = ""
    if include_jsonld:
        ld = (
            '<script type="application/ld+json">'
            + json.dumps(
                {
                    "@context": "https://schema.org",
                    "@graph": [
                        {
                            "@type": "NewsArticle",
                            "headline": title,
                            "datePublished": published_at.replace(" ", "T") + "+08:00",
                        }
                    ],
                },
                ensure_ascii=False,
            )
            + "</script>"
        )
    if mode == "summary":
        body = (
            f'<div class="content article-content content-text" id="text">'
            f'<div class="ai-summary" id="articleAiSummary">'
            f'<pre id="articleAiSummaryInner">{content}</pre></div>'
            f'<p class="copyright">免责声明</p></div>'
        )
    elif mode == "missing_body":
        body = ""
    else:
        body = f'<div class="content content-text" id="text"><p>{content}</p></div>'
    return (
        f'<html><head><meta charset="utf-8"><title>{title}_我的钢铁网</title>'
        f'{meta_tag}{ld}</head><body>'
        f'<h1 class="article-tit">{title}</h1>'
        f'<div class="content-info article-content-info">{visible_tag}'
        f'<span class="article-source">来源：我的钢铁网</span></div>'
        f"{body}</body></html>"
    ).encode("utf-8")


def _smm_html(
    content: str,
    *,
    visible_at: str = "2026-12-23 17:34:56",
    unix_dt: dt.datetime | None = None,
    title: str = "氧化铝现货指数全线下跌",
) -> bytes:
    script = ""
    if unix_dt is not None:
        ts = int(unix_dt.replace(tzinfo=SH_TZ).timestamp())
        script = f'<script>window.__DATA__={{"pubTimestamp":{ts}}};</script>'
    return (
        f'<html><head><meta charset="utf-8">'
        f"<title>{title}_有色快讯-上海有色网</title></head><body>"
        f'<div class="wrapper-left-content">'
        f'<h1 class="detail_title">{title}</h1>'
        f'<span>来源：SMM</span><span>{visible_at}</span>'
        f'<div class="detail_newsLiveDetailContentText__x">{content}</div>'
        f"</div>{script}</body></html>"
    ).encode("utf-8")


def _manifest_row(source: str, index: int, url: str, cache_file: str, status: str = "ok") -> dict:
    return {
        "source": source,
        "symbol": sb.SOURCE_SPECS[source]["symbol"],
        "index": str(index),
        "url": url,
        "cache_file": cache_file,
        "http_status": "200" if status == "ok" else "451",
        "final_url": url,
        "from_cache": "1",
        "fetched_at_utc": "2026-12-27T00:00:00+00:00",
        "sha256": "",
        "bytes": "0",
        "status": status,
        "error": "" if status == "ok" else status,
    }


def _write_case(workdir: Path, monkeypatch, pages: list[tuple[str, str, bytes, str]]):
    """pages: (source, url, html_bytes, status)."""
    monkeypatch.setattr(sb, "PROJECT_ROOT", workdir)
    monkeypatch.setattr(sb, "SCRATCH_DIR", workdir / "scratch")
    out_dir = workdir / "data" / "raw" / "rolling" / "spot8" / "bulletins"
    manifest = []
    for idx, (source, url, raw, status) in enumerate(pages, start=1):
        cache_path = out_dir / "evidence" / source / f"{idx:03d}_test.html"
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_bytes(raw)
        rel = cache_path.relative_to(workdir).as_posix()
        manifest.append(_manifest_row(source, idx, url, rel if status == "ok" else rel, status))
    return out_dir, manifest


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        return list(reader.fieldnames or []), list(reader)


def test_copy_url_lists_verbatim(workdir):
    src = workdir / "src"
    src.mkdir()
    for source in sb.SOURCE_ORDER:
        (src / sb.SOURCE_SPECS[source]["list_name"]).write_text(
            f"https://example.test/{source}/1\n\nhttps://example.test/{source}/2\n",
            encoding="utf-8",
        )
    out = workdir / "out"
    lists = sb.copy_url_lists(out, src)
    for source in sb.SOURCE_ORDER:
        assert len(lists[source]) == 2
        assert (out / "url_lists" / sb.SOURCE_SPECS[source]["list_name"]).read_bytes() == (
            src / sb.SOURCE_SPECS[source]["list_name"]
        ).read_bytes()


def test_qixia_exact_grade_range_midpoint_not_halfred_or_tonhuo():
    content = (
        "12月24日，山东栖霞产区晚富士库内成交零星。"
        "80#一二级半片红价格2.2元/斤附近，"
        "80#一二级价格2.4-3元/斤附近，"
        "80#统货价格1.5-1.8元/斤附近，果脯0.75元/斤附近。"
    )
    doc = sb.extract_mysteel_doc(
        _mysteel_html("Mysteel：山东栖霞产区晚富士苹果市场价格行情", content, mode="summary"),
        "https://ncp.mysteel.com/a/26122413/TEST.html",
    )
    assert doc["content_text"].startswith("12月24日")
    cand, reason, notes = sb.extract_candidate("qixia", doc)
    assert reason == ""
    assert cand is not None
    assert cand["raw_grade_text"] == "80#一二级"
    assert cand["raw_low"] == "2.4"
    assert cand["raw_high"] == "3"
    assert cand["raw_midpoint"] == "2.7"
    assert cand["price_kind"] == "range_midpoint"
    assert cand["raw_unit"] == "元/斤"
    assert cand["spot_price"] == pytest.approx(5400.0)
    assert "半片红" not in cand["excerpt"]
    assert "统货" not in cand["excerpt"]


def test_qixia_rejects_80_plus_and_ambiguous_quotes():
    doc = sb.extract_mysteel_doc(
        _mysteel_html(
            "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
            "12月24日，山东栖霞产区晚富士 80#以上一二级4.10元/斤。",
        ),
        "https://ncp.mysteel.com/a/26122413/A.html",
    )
    cand, reason, _ = sb.extract_candidate("qixia", doc)
    assert cand is None
    assert reason == "target_grade_not_found"

    doc2 = sb.extract_mysteel_doc(
        _mysteel_html(
            "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
            "12月24日，山东栖霞产区晚富士 80#一二级价格2.4-3元/斤，"
            "80#一二级价格3.2-3.4元/斤。",
        ),
        "https://ncp.mysteel.com/a/26122413/B.html",
    )
    cand2, reason2, _ = sb.extract_candidate("qixia", doc2)
    assert cand2 is not None
    assert "ambiguous_multiple_target_quotes" in reason2
    assert cand2["extract_reason"] == "ambiguous_multiple_target_quotes"


def test_cuier_first_grade_range_midpoint_and_location_guard():
    content = (
        "12月01日，河北崔尔庄市场红枣到货。各等级价格参考："
        "特级6.50-8.50元/公斤，一级5.50-6.60元/公斤，"
        "二级4.90-5.50元/公斤，三级4.00元/公斤。"
    )
    doc = sb.extract_mysteel_doc(
        _mysteel_html("Mysteel：河北崔尔庄市场红枣价格参考", content, mode="summary"),
        "https://ncp.mysteel.com/a/26120111/TEST.html",
    )
    cand, reason, _ = sb.extract_candidate("cuier", doc)
    assert reason == ""
    assert cand is not None
    assert cand["raw_grade_text"] == "一级灰枣"
    assert cand["raw_low"] == "5.5"
    assert cand["raw_high"] == "6.6"
    assert cand["raw_midpoint"] == "6.05"
    assert cand["raw_unit"] == "元/公斤"
    assert cand["spot_price"] == pytest.approx(6050.0)
    assert cand["raw_location_text"] == "河北崔尔庄"

    doc_other = sb.extract_mysteel_doc(
        _mysteel_html("红枣价格参考", "12月01日，新疆市场一级6.50元/公斤。"),
        "https://ncp.mysteel.com/a/26120111/OTHER.html",
    )
    cand_other, reason_other, _ = sb.extract_candidate("cuier", doc_other)
    assert cand_other is None
    assert reason_other == "location_not_cuier"


def test_huasheng_oilseed_mainstream_not_contract_or_tonghuo():
    content = (
        "10月31日，河南大型油厂花生通货收购报价8150元/吨，主流成交价格8000元/吨；"
        "油料米合同价格7750元/吨，主流成交价格6800-7000元/吨，以质论价，高水分拒收。"
    )
    doc = sb.extract_mysteel_doc(
        _mysteel_html("Mysteel：10月31日河南油料花生市场动态", content),
        "https://ncp.mysteel.com/a/25103110/TEST.html",
    )
    cand, reason, _ = sb.extract_candidate("huasheng", doc)
    assert reason == ""
    assert cand is not None
    assert cand["raw_grade_text"] == "油料米主流成交价"
    assert cand["raw_low"] == "6800"
    assert cand["raw_high"] == "7000"
    assert cand["raw_midpoint"] == "6900"
    assert cand["spot_price"] == pytest.approx(6900.0)
    assert "7750" not in cand["raw_price_text"]
    assert "8000" not in cand["raw_price_text"]

    contract_only = (
        "10月31日，河南大型油厂花生通货收购报价8150元/吨，主流成交价格8000元/吨；"
        "油料米合同价格7750元/吨，以质论价。"
    )
    doc2 = sb.extract_mysteel_doc(
        _mysteel_html("Mysteel：10月31日河南油料花生市场动态", contract_only),
        "https://ncp.mysteel.com/a/25103110/TEST2.html",
    )
    cand2, reason2, _ = sb.extract_candidate("huasheng", doc2)
    assert cand2 is None
    assert reason2 == "oilseed_contract_only_no_mainstream"


def test_dadou_qingdao_not_tianjin_and_other_port_guard():
    content = (
        "10月23日，天津港口进口大豆净粮价4230元/吨，"
        "青岛港进口大豆净粮价格4250元/吨。"
    )
    doc = sb.extract_mysteel_doc(
        _mysteel_html("Mysteel: 10月23日进口大豆港口价格", content, mode="summary"),
        "https://ncp.mysteel.com/a/26102312/TEST.html",
    )
    cand, reason, _ = sb.extract_candidate("dadou", doc)
    assert reason == ""
    assert cand is not None
    assert cand["raw_location_text"] == "青岛港"
    assert cand["raw_price_text"].startswith("4250")
    assert cand["spot_price"] == pytest.approx(4250.0)

    doc2 = sb.extract_mysteel_doc(
        _mysteel_html(
            "Mysteel: 10月23日进口大豆港口价格",
            "10月23日，天津港和青岛港进口大豆净粮价格4230元/吨。",
        ),
        "https://ncp.mysteel.com/a/26102312/TEST2.html",
    )
    cand2, reason2, _ = sb.extract_candidate("dadou", doc2)
    assert cand2 is None
    assert reason2 == "qingdao_netgrain_quote_not_found"


def test_smm_national_not_regional_and_basis_rejected():
    content = (
        "氧化铝现货：12月23日SMM氧化铝指数报2635.72元/吨，较上一交易日下跌0.70元/吨；"
        "SMM山东氧化铝指数报2620.31元/吨；SMM河南氧化铝指数报2650.46元/吨。"
    )
    ts = dt.datetime(2026, 12, 23, 17, 34, 56)
    doc = sb.extract_smm_doc(
        _smm_html(content, visible_at=ts.strftime("%Y-%m-%d %H:%M:%S"), unix_dt=ts),
        "https://news.smm.cn/live/detail/TEST",
    )
    assert doc["timestamp_conflict"] is False
    assert doc["published_at"] == "2026-12-23 17:34:56"
    cand, reason, _ = sb.extract_candidate("aosmm", doc)
    assert reason == ""
    assert cand is not None
    assert cand["raw_price_text"].startswith("2635.72")
    assert cand["raw_location_text"] == "全国"
    assert cand["spot_price"] == pytest.approx(2635.72)

    basis = (
        "基差日报：据SMM数据，12月23日SMM氧化铝指数对主力合约11点30分最新成交价升水40.77元/吨。"
    )
    doc_basis = sb.extract_smm_doc(
        _smm_html(basis, visible_at="2026-12-23 17:00:00", unix_dt=ts),
        "https://news.smm.cn/live/detail/BASIS",
    )
    cand_b, reason_b, _ = sb.extract_candidate("aosmm", doc_basis)
    assert cand_b is None
    assert reason_b == "basis_report_not_spot_index"


def test_late_release_and_missing_timestamp_never_in_quotes(workdir, monkeypatch):
    late_content = "氧化铝现货：12月1日SMM氧化铝指数报2638.32元/吨，较上一交易日下跌0.32元/吨。"
    late_ts = dt.datetime(2026, 12, 1, 18, 35, 48)
    qixia_content = (
        "2026年12月24日，山东栖霞产区晚富士80#一二级价格2.4-3元/斤附近，"
        "80#统货价格1.5-1.8元/斤附近。"
    )
    pages = [
        (
            "aosmm",
            "https://news.smm.cn/live/detail/LATE",
            _smm_html(
                late_content,
                visible_at=late_ts.strftime("%Y-%m-%d %H:%M:%S"),
                unix_dt=late_ts,
            ),
            "ok",
        ),
        (
            "qixia",
            "https://ncp.mysteel.com/a/26122413/NOTIME.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                qixia_content,
                visible_at=None,
                meta_publish="",
                include_jsonld=False,
            ),
            "ok",
        ),
    ]
    out_dir, manifest = _write_case(workdir, monkeypatch, pages)
    result = sb.build_outputs(out_dir, manifest, write=True)
    assert result["quotes"] == []
    reasons = {r["reason"]: r for r in result["references"]}
    assert reasons["late_release_after_1800"]["trade_date"] == "2026-12-01"
    assert reasons["late_release_after_1800"]["published_at"] == "2026-12-01 18:35:48"
    missing = reasons["timestamp_missing"]
    assert missing["trade_date"] == "2026-12-24"
    assert missing["published_at"] == ""
    assert missing["actual_date"] == "2026-12-24"
    assert "actual date only" in missing["notes"]
    assert "never" in result["audit"]["time_lock"]["unknown_release_time"]


def test_official_timestamp_not_inferred_from_url_and_date_mismatch(workdir, monkeypatch):
    content = (
        "12月1日，山东栖霞产区晚富士80#一二级价格2.4-3元/斤附近，"
        "80#统货价格1.5-1.8元/斤附近。"
    )
    pages = [
        (
            "qixia",
            "https://ncp.mysteel.com/a/26120110/URLSAYS_DEC1.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                content,
                published_at="2026-12-02 09:00:00",
                visible_at="2026-12-02 09:00",
            ),
            "ok",
        )
    ]
    out_dir, manifest = _write_case(workdir, monkeypatch, pages)
    result = sb.build_outputs(out_dir, manifest, write=True)
    assert result["quotes"] == []
    ref = result["references"][0]
    assert ref["reason"] == "published_not_on_trade_date"
    assert ref["published_at"] == "2026-12-02 09:00:00"
    assert ref["actual_date"] == "2026-12-01"
    assert ref["trade_date"] == "2026-12-01"


def test_smm_timestamp_conflict_rejected(workdir, monkeypatch):
    content = "氧化铝现货：12月23日SMM氧化铝指数报2635.72元/吨，较上一交易日下跌0.70元/吨。"
    vis = dt.datetime(2026, 12, 23, 17, 0, 0)
    other = dt.datetime(2026, 12, 23, 18, 30, 0)
    pages = [
        (
            "aosmm",
            "https://news.smm.cn/live/detail/CONFLICT",
            _smm_html(content, visible_at=vis.strftime("%Y-%m-%d %H:%M:%S"), unix_dt=other),
            "ok",
        )
    ]
    out_dir, manifest = _write_case(workdir, monkeypatch, pages)
    result = sb.build_outputs(out_dir, manifest, write=True)
    assert result["quotes"] == []
    ref = result["references"][0]
    assert ref["reason"] == "timestamp_conflict"
    assert ref["published_at"] == "2026-12-23 17:00:00"


def test_unit_mismatch_rejected_to_references(workdir, monkeypatch):
    content = "12月24日，山东栖霞产区晚富士80#一二级价格5.0元/公斤。"
    pages = [
        (
            "qixia",
            "https://ncp.mysteel.com/a/26122413/UNIT.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情", content, mode="summary"
            ),
            "ok",
        )
    ]
    out_dir, manifest = _write_case(workdir, monkeypatch, pages)
    result = sb.build_outputs(out_dir, manifest, write=True)
    assert result["quotes"] == []
    ref = result["references"][0]
    assert "unexpected_unit:元/公斤" in ref["reason"]
    assert ref["raw_low"] == "5"
    assert ref["raw_unit"] == "元/公斤"


def test_build_outputs_headings_evidence_ranges_dedup_and_conflict(workdir, monkeypatch):
    qixia_a = (
        "12月24日，山东栖霞产区晚富士80#一二级价格2.4-3元/斤附近，"
        "80#统货价格1.5-1.8元/斤附近。"
    )
    cuier = (
        "12月01日，河北崔尔庄市场红枣一级5.50-6.60元/公斤，"
        "特级6.50-8.50元/公斤，二级4.90-5.50元/公斤。"
    )
    huasheng = (
        "10月31日，河南大型油厂油料米合同价格7750元/吨，"
        "主流成交价格6800-7000元/吨。"
    )
    dadou = "10月23日，青岛港进口大豆净粮价格4250元/吨。"
    smm = "氧化铝现货：12月23日SMM氧化铝指数报2635.72元/吨，较上一交易日下跌0.70元/吨。"
    smm_ts = dt.datetime(2026, 12, 23, 17, 34, 56)
    pages = [
        (
            "qixia",
            "https://ncp.mysteel.com/a/26122413/A.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                qixia_a,
                published_at="2026-12-24 13:38:00",
                visible_at="2026-12-24 13:38",
                mode="summary",
            ),
            "ok",
        ),
        (
            "qixia",
            "https://ncp.mysteel.com/a/26122413/B.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                qixia_a,
                published_at="2026-12-24 13:38:00",
                visible_at="2026-12-24 13:38",
                mode="summary",
            ),
            "ok",
        ),
        (
            "qixia",
            "https://ncp.mysteel.com/a/26122513/CONFLICT.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                "12月25日，山东栖霞产区晚富士80#一二级价格2.5元/斤。",
                published_at="2026-12-25 10:00:00",
                visible_at="2026-12-25 10:00",
                mode="summary",
            ),
            "ok",
        ),
        (
            "qixia",
            "https://ncp.mysteel.com/a/26122513/CONFLICT2.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                "12月25日，山东栖霞产区晚富士80#一二级价格2.8元/斤。",
                published_at="2026-12-25 10:05:00",
                visible_at="2026-12-25 10:05",
                mode="summary",
            ),
            "ok",
        ),
        (
            "cuier",
            "https://ncp.mysteel.com/a/26120111/C.html",
            _mysteel_html(
                "Mysteel：河北崔尔庄市场红枣价格参考",
                cuier,
                published_at="2026-12-01 11:17:00",
                visible_at="2026-12-01 11:17",
                mode="summary",
            ),
            "ok",
        ),
        (
            "huasheng",
            "https://ncp.mysteel.com/a/25103110/H.html",
            _mysteel_html(
                "Mysteel：10月31日河南油料花生市场动态",
                huasheng,
                published_at="2025-10-31 10:39:41",
                visible_at="2025-10-31 10:39",
                mode="body",
            ),
            "ok",
        ),
        (
            "dadou",
            "https://ncp.mysteel.com/a/26102312/D.html",
            _mysteel_html(
                "Mysteel: 10月23日进口大豆港口价格",
                dadou,
                published_at="2026-10-23 12:01:02",
                visible_at="2026-10-23 12:01",
                mode="summary",
            ),
            "ok",
        ),
        (
            "aosmm",
            "https://news.smm.cn/live/detail/AO",
            _smm_html(
                smm,
                visible_at=smm_ts.strftime("%Y-%m-%d %H:%M:%S"),
                unix_dt=smm_ts,
            ),
            "ok",
        ),
        (
            "qixia",
            "https://ncp.mysteel.com/a/26120110/BLOCKED.html",
            (
                "<html><title>您的访问请求可能对网站造成安全威胁"
                "，请求已被阻断。</title></html>"
            ).encode("utf-8"),
            "ok",
        ),
        (
            "dadou",
            "https://ncp.mysteel.com/a/26102312/FAILED.html",
            b"",
            "fetch_error",
        ),
    ]
    out_dir, manifest = _write_case(workdir, monkeypatch, pages)
    sb.build_outputs(out_dir, manifest, write=True)

    quote_fields, quotes = _read_csv(out_dir / "quotes.csv")
    assert quote_fields == sb.QUOTES_COLUMNS
    assert len(quotes) == 5
    assert {q["symbol"] for q in quotes} == {"AP", "CJ", "PK", "b", "ao"}
    for q in quotes:
        assert q["unit"] == "CNY/t"
        assert q["published_at"] <= q["trade_date"] + " 18:00:00"
        assert q["published_at"].startswith(q["trade_date"])
        assert not Path(q["evidence"]).is_absolute()
        assert (workdir / q["evidence"]).exists()

    range_fields, ranges = _read_csv(out_dir / "range_details.csv")
    assert range_fields == sb.RANGE_COLUMNS
    ap_range = next(r for r in ranges if r["symbol"] == "AP")
    assert ap_range["price_kind"] == "range_midpoint"
    assert ap_range["raw_low"] == "2.4"
    assert ap_range["raw_high"] == "3"
    assert ap_range["raw_midpoint"] == "2.7"
    assert ap_range["raw_unit"] == "元/斤"
    assert "中点" in next(q for q in quotes if q["symbol"] == "AP")["grade"]

    ref_fields, refs = _read_csv(out_dir / "references.csv")
    assert ref_fields == sb.REFERENCE_COLUMNS
    reasons = [r["reason"] for r in refs]
    assert reasons.count("duplicate_same_symbol_date_same_price") == 1
    assert reasons.count("conflicting_same_symbol_date_prices") == 2
    assert any(r.startswith("fetch_issue:") for r in reasons)
    assert any(r == "blocked_waf_or_challenge" for r in reasons)


def test_duplicate_same_date_same_price_only_one_quote(workdir, monkeypatch):
    content = (
        "12月24日，山东栖霞产区晚富士80#一二级价格2.4-3元/斤附近，"
        "80#统货价格1.5-1.8元/斤附近。"
    )
    pages = [
        (
            "qixia",
            f"https://ncp.mysteel.com/a/26122413/{i}.html",
            _mysteel_html(
                "Mysteel：山东栖霞产区晚富士苹果市场价格行情",
                content,
                published_at="2026-12-24 13:38:00",
                visible_at="2026-12-24 13:38",
                mode="summary",
            ),
            "ok",
        )
        for i in range(2)
    ]
    out_dir, manifest = _write_case(workdir, monkeypatch, pages)
    result = sb.build_outputs(out_dir, manifest, write=True)
    assert len(result["quotes"]) == 1
    assert result["references"][0]["reason"] == "duplicate_same_symbol_date_same_price"
