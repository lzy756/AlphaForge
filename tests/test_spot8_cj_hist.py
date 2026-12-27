"""Thorough offline tests for scripts/spot8_cj_hist.py (suffix cj_hist)."""

from __future__ import annotations

import csv
import json
import urllib.parse
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from scripts import spot8_cj_hist as cjh

EVIDENCE_SINA = (
    "data/raw/rolling/spot8/cj_hist/cache/sina/doc-inkeypiy2629350.html"
)
EVIDENCE_JQKA = (
    "data/raw/rolling/spot8/cj_hist/cache/10jqka/c674039168.html"
)


def sina_url(
    date: str = "2026-12-22",
    doc: str = "doc-inkeypiy2629350",
    kind: str = "fmnews",
) -> str:
    return f"https://finance.sina.com.cn/money/future/{kind}/{date}/{doc}.shtml"


def jqka_desktop_url(date: str = "20261222", aid: str = "674039168") -> str:
    return f"https://news.10jqka.com.cn/{date}/c{aid}.shtml"


def jqka_mobile_url(aid: str = "674039168") -> str:
    return f"https://m.10jqka.com.cn/m{aid}_futures/"


def sina_cj_html(
    phrase: str = "现货方面，河北一级灰枣现货价格4.50元/公斤",
    pub: str | None = "2026-12-22T10:03:51+08:00",
    source: str = "来源：华泰期货",
    extra: str = "",
    meta_prop: str = "bytedance:published_time",
) -> str:
    meta = (
        f'<meta property="{meta_prop}" content="{pub}" />'
        if pub is not None
        else ""
    )
    return f"""<html><head><title>红枣早报_新浪财经</title>{meta}</head>
    <body><p>{source} 市场要闻与重要数据</p>
    <p>期货方面，昨日收盘红枣2705合约5310元/吨。{phrase}，较前一日变动+0.00元/公斤。{extra}</p>
    </body></html>"""


def jqka_cj_html(
    phrase: str = "现货方面，河北一级灰枣现货价格4.50元/公斤",
    ts: str | None = "2026-12-22 10:03:51",
    source: str = "来源：华泰期货",
    extra: str = "",
    canonical: str | None = None,
    meta_time: str | None = None,
) -> str:
    time_html = f'<span class="time">{ts}</span>' if ts is not None else ""
    meta = (
        f'<meta property="article:published_time" content="{meta_time}" />'
        if meta_time is not None
        else ""
    )
    link = (
        f'<link rel="canonical" href="{canonical}" />'
        if canonical is not None
        else ""
    )
    return f"""<html><head><title>红枣早报_同花顺财经</title>{meta}{link}</head>
    <body>{time_html}<h1>华泰期货果蔬品日报</h1>
    <p>{source} 市场要闻与重要数据</p>
    <p>期货方面，红枣2705合约5310元/吨。{phrase}，较前一日变动+0.00元/公斤。{extra}</p>
    </body></html>"""


def make_env(tmp_path: Path, trade_dates: list[str] | None = None):
    root = tmp_path
    out = root / "data" / "raw" / "rolling" / "spot8" / "cj_hist"
    cache = out / "cache"
    sina = cache / "sina"
    jqka = cache / "10jqka"
    sina.mkdir(parents=True, exist_ok=True)
    jqka.mkdir(parents=True, exist_ok=True)
    seed = root / "config" / "spot8_seeds" / "cj_hist.txt"
    seed.parent.mkdir(parents=True, exist_ok=True)
    accepted = (
        root / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
    )
    accepted.parent.mkdir(parents=True, exist_ok=True)
    returns = root / "data" / "processed" / "rolling" / "real_returns.parquet"
    returns.parent.mkdir(parents=True, exist_ok=True)
    dates = trade_dates or ["2026-12-22", "2026-12-23", "2026-12-24"]
    pd.DataFrame({"trade_date": dates}).to_parquet(returns)
    return root, out, cache, sina, jqka, seed, accepted, returns


def write_seed(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def run_collect(
    root: Path,
    out: Path,
    cache: Path,
    seed: Path,
    accepted: Path,
    returns: Path,
    **kwargs,
) -> dict:
    return cjh.collect(
        out_dir=out,
        cache_dir=cache,
        seed_path=seed,
        accepted_path=accepted,
        returns_path=returns,
        project_root=root,
        delay=0,
        **kwargs,
    )


class FakeResponse:
    def __init__(self, status: int, content: bytes | str = "") -> None:
        self.status_code = status
        if isinstance(content, bytes):
            self.content = content
            try:
                self.text = content.decode("utf-8")
            except UnicodeDecodeError:
                self.text = content.decode("gb18030", errors="replace")
        else:
            self.content = content.encode("utf-8")
            self.text = content


def test_approved_benchmark_constants() -> None:
    assert cjh.CJ_SOURCE == "华泰期货_河北一级灰枣早报_按发布日"
    assert cjh.CJ_GRADE == "一级灰枣（未注明采价时刻，可能引用前一日）"
    assert cjh.CJ_LOCATION == "河北"
    assert cjh.CJ_TAX == "未注明"
    assert cjh.CJ_UNIT == "CNY/t"
    assert cjh.OWN_EVIDENCE_PREFIX == "data/raw/rolling/spot8/cj_hist/"
    assert cjh.build_parser().parse_args([]).delay == 2.5


def test_parse_sina_cj_exact_range_and_older_wording() -> None:
    parsed = cjh.parse_sina_cj(
        sina_cj_html("现货方面，河北一级灰枣现货价格4.50元/公斤"),
        sina_url(),
    )
    assert parsed["match"] is True
    assert parsed["midpoint"] == Decimal("4500.00")
    assert parsed["published_at"] == "2026-12-22 10:03:51"
    assert parsed["url_date"].isoformat() == "2026-12-22"
    assert parsed["has_huatai"] is True
    assert parsed["source_kind"] == "sina"

    ranged = cjh.parse_sina_cj(
        sina_cj_html("现货方面，河北一级灰枣现货价格4.20-4.50元/公斤"),
        sina_url(),
    )
    assert ranged["match"] is True
    assert ranged["low"] == Decimal("4200")
    assert ranged["high"] == Decimal("4500")
    assert ranged["midpoint"] == Decimal("4350")
    assert ranged["is_range"] is True

    older = cjh.parse_sina_cj(
        sina_cj_html("现货方面，据钢联数据，河北一级灰枣现货价格9.1元/公斤"),
        sina_url("2024-11-28", "doc-incxqkku2869917", "roll"),
    )
    assert older["match"] is True
    assert older["midpoint"] == Decimal("9100")
    assert older["url_date"].isoformat() == "2024-11-28"

    to_range = cjh.parse_sina_cj(
        sina_cj_html("现货方面: 据钢联数据, 河北一级灰枣现货价格4.5至4.8元/公斤"),
        sina_url("2025-04-18", "doc-inetqqst8012053", "rese"),
    )
    assert to_range["match"] is True
    assert to_range["midpoint"] == Decimal("4650")
    assert to_range["is_range"] is True


def test_parse_sina_cj_requires_exact_seconds_and_timezone() -> None:
    minute_only = cjh.parse_sina_cj(
        sina_cj_html(pub="2026-12-22T10:03+08:00"),
        sina_url(),
    )
    assert minute_only["published_dt"] is None
    assert minute_only["published_at"] == ""

    utc = cjh.parse_sina_cj(
        sina_cj_html(pub="2026-12-22T02:03:51Z"),
        sina_url(),
    )
    assert utc["published_at"] == "2026-12-22 10:03:51"

    fallback = sina_cj_html(pub=None).replace(
        "</body>", "<script>published at 2026-12-22 10:03:51</script></body>"
    )
    parsed = cjh.parse_sina_cj(fallback, sina_url())
    assert parsed["published_at"] == "2026-12-22 10:03:51"

    no_url_date = cjh.parse_sina_cj(
        sina_cj_html(), "https://finance.sina.com.cn/money/future/doc-abc.shtml"
    )
    assert no_url_date["url_date"] is None


def test_parse_10jqka_cj_desktop_mobile_and_timestamps() -> None:
    parsed = cjh.parse_10jqka_cj(
        jqka_cj_html(), jqka_desktop_url("20261222", "674039168")
    )
    assert parsed["match"] is True
    assert parsed["midpoint"] == Decimal("4500.00")
    assert parsed["published_at"] == "2026-12-22 10:03:51"
    assert parsed["url_date"].isoformat() == "2026-12-22"
    assert parsed["has_huatai"] is True
    assert parsed["source_kind"] == "10jqka"

    meta_only = cjh.parse_10jqka_cj(
        jqka_cj_html(ts=None, meta_time="2026-12-22T10:03:51+08:00"),
        jqka_desktop_url("20261222", "674039168"),
    )
    assert meta_only["published_at"] == "2026-12-22 10:03:51"

    mobile = cjh.parse_10jqka_cj(
        jqka_cj_html(canonical=jqka_desktop_url("20261222", "674039168")),
        jqka_mobile_url("674039168"),
    )
    assert mobile["url_date"].isoformat() == "2026-12-22"
    assert mobile["published_at"] == "2026-12-22 10:03:51"

    mobile_no_canonical = cjh.parse_10jqka_cj(
        jqka_cj_html(), jqka_mobile_url("674039168")
    )
    assert mobile_no_canonical["url_date"] is None

    minute_only = cjh.parse_10jqka_cj(
        jqka_cj_html(ts="2026-12-22 10:03"),
        jqka_desktop_url("20261222", "674039168"),
    )
    assert minute_only["published_dt"] is None
    assert minute_only["published_at"] == ""


def test_parse_rejects_other_benchmarks_units_and_grade_variants() -> None:
    for phrase in (
        "现货方面，河北一级灰枣均价6.94元/公斤",
        "现货方面，河北一级灰枣现货价格7900元/吨",
        "现货方面，河北市场一级灰枣现货价格6.90元/公斤",
        "现货方面，河北一级灰枣（期货二级）现货价格6.80元/公斤",
        "现货方面，河北崔尔庄到货一级灰枣价格6.80元/公斤",
    ):
        parsed = cjh.parse_sina_cj(sina_cj_html(phrase), sina_url())
        assert parsed["match"] is False
        quote, ref, _ = cjh.evaluate_cj(
            sina_url(),
            sina_cj_html(phrase),
            EVIDENCE_SINA,
            {"2026-12-22"},
            set(),
        )
        assert quote is None and ref is not None
        assert "未匹配" in ref["reason"]


@pytest.mark.parametrize(
    "token", ["市场一级", "交易市场一级", "期货二级", "崔尔庄到货", "广东批发", "周均价"]
)
def test_evaluate_rejects_mismatch_context_tokens(token: str) -> None:
    phrase = f"现货方面，{token}，河北一级灰枣现货价格4.50元/公斤"
    quote, ref, meta = cjh.evaluate_cj(
        sina_url(),
        sina_cj_html(phrase),
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert quote is None and ref is not None
    assert "口径" in ref["reason"]
    assert token in ref["reason"]
    assert token in meta["mismatch_tokens"]


def test_evaluate_accepts_sina_and_10jqka_exact_quotes() -> None:
    quote, ref, meta = cjh.evaluate_cj(
        sina_url(),
        sina_cj_html("现货方面，河北一级灰枣现货价格4.50元/公斤"),
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert ref is None and quote is not None
    assert quote == {
        "symbol": "CJ",
        "trade_date": "2026-12-22",
        "spot_price": "4500",
        "unit": "CNY/t",
        "published_at": "2026-12-22 10:03:51",
        "source": cjh.CJ_SOURCE,
        "url": sina_url(),
        "grade": cjh.CJ_GRADE,
        "location": "河北",
        "tax": "未注明",
        "evidence": EVIDENCE_SINA,
    }
    assert meta["source_kind"] == "sina"
    assert meta["is_range"] is False

    ranged_html = sina_cj_html("现货方面，河北一级灰枣现货价格4.20-4.50元/公斤")
    ranged_quote, ranged_ref, ranged_meta = cjh.evaluate_cj(
        sina_url(),
        ranged_html,
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert ranged_ref is None and ranged_quote is not None
    assert ranged_quote["spot_price"] == "4350"
    assert ranged_quote["grade"] == cjh.CJ_GRADE + "（区间中点）"
    assert ranged_meta["low"] == "4200"
    assert ranged_meta["high"] == "4500"
    assert ranged_meta["is_range"] is True

    jqka_quote, jqka_ref, jqka_meta = cjh.evaluate_cj(
        jqka_desktop_url("20261222", "674039168"),
        jqka_cj_html(phrase="现货方面，据钢联数据，河北一级灰枣现货价格4.5元/公斤"),
        EVIDENCE_JQKA,
        {"2026-12-22"},
        set(),
    )
    assert jqka_ref is None and jqka_quote is not None
    assert jqka_quote["spot_price"] == "4500"
    assert jqka_quote["published_at"] == "2026-12-22 10:03:51"
    assert jqka_quote["grade"] == cjh.CJ_GRADE
    assert jqka_meta["source_kind"] == "10jqka"


def test_evaluate_time_date_source_and_calendar_rejections() -> None:
    url = sina_url()
    phrase = "现货方面，河北一级灰枣现货价格4.50元/公斤"
    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase, pub="2026-12-22T18:00:00+08:00"),
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert ref is None and quote is not None
    assert quote["published_at"] == "2026-12-22 18:00:00"

    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase, pub="2026-12-22T18:00:01+08:00"),
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert quote is None and "晚于18:00" in ref["reason"]

    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase, pub="2026-12-23T10:00:00+08:00"),
        EVIDENCE_SINA,
        {"2026-12-22", "2026-12-23"},
        set(),
    )
    assert quote is None and "URL日期不一致" in ref["reason"]

    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase, pub="2026-12-22T10:03+08:00"),
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert quote is None and "发布时间" in ref["reason"]

    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase, source="来源：某期货"),
        EVIDENCE_SINA,
        {"2026-12-22"},
        set(),
    )
    assert quote is None and "华泰期货" in ref["reason"]

    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase),
        EVIDENCE_SINA,
        {"2026-12-23"},
        set(),
    )
    assert quote is None and "非real_returns交易日" in ref["reason"]

    quote, ref, _ = cjh.evaluate_cj(
        url,
        sina_cj_html(phrase),
        EVIDENCE_SINA,
        {"2026-12-22"},
        {("CJ", "2026-12-22")},
    )
    assert quote is None and "accepted_rows" in ref["reason"]

    quote, ref, _ = cjh.evaluate_cj(
        jqka_mobile_url("674039168"),
        jqka_cj_html(),
        EVIDENCE_JQKA,
        {"2026-12-22"},
        set(),
    )
    assert quote is None and "URL缺少文章日期" in ref["reason"]


def test_evaluate_evidence_path_validation() -> None:
    url = sina_url()
    html = sina_cj_html()
    for bad_evidence in (
        "data/raw/rolling/spot8/pulse/cache/cj/doc-inkeypiy2629350.html",
        "C:/data/raw/rolling/spot8/cj_hist/cache/sina/doc-inkeypiy2629350.html",
        "data/raw/rolling/spot8/cj_hist/../pulse/cache/cj/x.html",
        "data/raw/rolling/spot8/cj_hist\\cache\\sina\\doc-inkeypiy2629350.html",
        "data/raw/rolling/spot8/cj_hist/",
    ):
        quote, ref, _ = cjh.evaluate_cj(
            url, html, bad_evidence, {"2026-12-22"}, set()
        )
        assert quote is None
        assert "证据路径" in ref["reason"]

    assert cjh.is_valid_evidence(EVIDENCE_SINA) is True
    assert cjh.is_valid_evidence(EVIDENCE_JQKA) is True


def test_load_accepted_skips_external_cj_but_keeps_own_evidence(tmp_path: Path) -> None:
    accepted = tmp_path / "accepted_rows.csv"
    accepted.write_text(
        "symbol,trade_date,url,evidence\n"
        "CJ,2026-12-22,https://external,"
        "data/raw/rolling/spot8/pulse/cache/cj/doc-a.html\n"
        "CJ,2026-12-23,https://own,"
        "data/raw/rolling/spot8/cj_hist/cache/sina/doc-b.html\n"
        "CJ,2026-12-24,https://own-backslash,"
        "data\\raw\\rolling\\spot8\\cj_hist\\cache\\sina\\doc-c.html\n"
        "AP,2026-12-25,https://other,"
        "data/raw/rolling/spot8/cj_hist/cache/sina/doc-d.html\n",
        encoding="utf-8",
    )
    dates = cjh.load_accepted(accepted)
    assert dates == {("CJ", "2026-12-22")}
    assert cjh.load_accepted(tmp_path / "missing.csv") == set()


def test_collect_offline_outputs_schema_and_audit(tmp_path: Path) -> None:
    root, out, cache, sina, jqka, seed, accepted, returns = make_env(tmp_path)
    url_a = sina_url("2026-12-22", "doc-a")
    url_b = jqka_desktop_url("20261223", "700001")
    url_c = sina_url("2026-12-24", "doc-c")
    url_missing = sina_url("2026-12-25", "doc-missing")
    (sina / "doc-a.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣现货价格4.50元/公斤",
            pub="2026-12-22T10:03:51+08:00",
        ),
        encoding="utf-8",
    )
    (jqka / "c700001.html").write_text(
        jqka_cj_html(
            "现货方面，据钢联数据，河北一级灰枣现货价格4.20-4.50元/公斤",
            ts="2026-12-23 09:30:00",
        ).replace("2026-12-23 09:30:00", "2026-12-23 09:30:00"),
        encoding="utf-8",
    )
    (sina / "doc-c.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣均价4.50元/公斤",
            pub="2026-12-24T10:03:51+08:00",
        ),
        encoding="utf-8",
    )
    write_seed(seed, [url_a, url_b, url_c, url_missing])

    audit = run_collect(root, out, cache, seed, accepted, returns)
    assert audit["quotes_rows"] == 2
    assert audit["references_rows"] == 1
    assert audit["seed_urls"] == 4
    assert audit["missing_cache"] == [url_missing]
    assert audit["benchmarks"]["CJ"]["source"] == cjh.CJ_SOURCE
    assert audit["discover"]["enabled"] is False

    with (out / "quotes.csv").open(encoding="utf-8", newline="") as fh:
        assert csv.DictReader(fh).fieldnames == cjh.QUOTE_FIELDS
    with (out / "references.csv").open(encoding="utf-8", newline="") as fh:
        assert csv.DictReader(fh).fieldnames == cjh.REFERENCE_FIELDS
    quotes = read_csv(out / "quotes.csv")
    refs = read_csv(out / "references.csv")
    assert [row["trade_date"] for row in quotes] == ["2026-12-22", "2026-12-23"]
    assert [row["spot_price"] for row in quotes] == ["4500", "4350"]
    assert quotes[0]["grade"] == cjh.CJ_GRADE
    assert quotes[1]["grade"] == cjh.CJ_GRADE + "（区间中点）"
    for row in quotes:
        assert row["symbol"] == "CJ"
        assert row["unit"] == "CNY/t"
        assert row["source"] == cjh.CJ_SOURCE
        assert row["location"] == "河北"
        assert row["tax"] == "未注明"
        assert row["evidence"].startswith(cjh.OWN_EVIDENCE_PREFIX)
        assert "\\" not in row["evidence"]
        assert not Path(row["evidence"]).is_absolute()
        assert (root / row["evidence"]).exists()
        assert row["published_at"] <= row["trade_date"] + " 18:00:00"
    assert len(refs) == 1
    assert refs[0]["trade_date"] == "2026-12-24"
    assert "未匹配" in refs[0]["reason"]
    assert refs[0]["evidence"].startswith(cjh.OWN_EVIDENCE_PREFIX)

    audit_json = json.loads((out / "audit.json").read_text(encoding="utf-8"))
    assert audit_json["quotes_rows"] == 2
    assert audit_json["references_rows"] == 1
    assert audit_json["quotes"][0]["evidence_sha256"]
    assert audit_json["cache_sina"].endswith("cj_hist/cache/sina")
    assert audit_json["cache_10jqka"].endswith("cj_hist/cache/10jqka")


def test_collect_conflicting_and_duplicate_same_day_prices(tmp_path: Path) -> None:
    root, out, cache, sina, jqka, seed, accepted, returns = make_env(tmp_path)
    # 2026-12-22: conflicting prices -> all rows go to references.
    (sina / "doc-c1.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣现货价格4.50元/公斤",
            pub="2026-12-22T10:00:00+08:00",
        ),
        encoding="utf-8",
    )
    (jqka / "c700002.html").write_text(
        jqka_cj_html(
            "现货方面，河北一级灰枣现货价格4.60元/公斤",
            ts="2026-12-22 10:10:00",
        ),
        encoding="utf-8",
    )
    # 2026-12-23: duplicate identical price -> one quote, one reference.
    (sina / "doc-c2.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣现货价格4.50元/公斤",
            pub="2026-12-23T10:00:00+08:00",
        ),
        encoding="utf-8",
    )
    (jqka / "c700003.html").write_text(
        jqka_cj_html(
            "现货方面，河北一级灰枣现货价格4.50元/公斤",
            ts="2026-12-23 10:10:00",
        ),
        encoding="utf-8",
    )
    write_seed(
        seed,
        [
            sina_url("2026-12-22", "doc-c1"),
            jqka_desktop_url("20261222", "700002"),
            sina_url("2026-12-23", "doc-c2"),
            jqka_desktop_url("20261223", "700003"),
        ],
    )
    audit = run_collect(root, out, cache, seed, accepted, returns)
    assert audit["quotes_rows"] == 1
    assert audit["references_rows"] == 3
    quotes = read_csv(out / "quotes.csv")
    refs = read_csv(out / "references.csv")
    assert [row["trade_date"] for row in quotes] == ["2026-12-23"]
    conflicts = [row for row in refs if "冲突" in row["reason"]]
    duplicates = [row for row in refs if "重复同价" in row["reason"]]
    assert len(conflicts) == 2
    assert {row["trade_date"] for row in conflicts} == {"2026-12-22"}
    assert {row["spot_price"] for row in conflicts} == {"4500", "4600"}
    assert len(duplicates) == 1
    assert duplicates[0]["trade_date"] == "2026-12-23"
    assert duplicates[0]["spot_price"] == "4500"


def test_collect_accepted_external_skipped_own_kept_and_idempotent(
    tmp_path: Path,
) -> None:
    root, out, cache, sina, _jqka, seed, accepted, returns = make_env(tmp_path)
    (sina / "doc-a.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣现货价格4.50元/公斤",
            pub="2026-12-22T10:00:00+08:00",
        ),
        encoding="utf-8",
    )
    (sina / "doc-b.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣现货价格4.60元/公斤",
            pub="2026-12-23T10:00:00+08:00",
        ),
        encoding="utf-8",
    )
    write_seed(seed, [sina_url("2026-12-22", "doc-a"), sina_url("2026-12-23", "doc-b")])
    accepted.write_text(
        "symbol,trade_date,url,evidence\n"
        "CJ,2026-12-22,https://external,"
        "data/raw/rolling/spot8/pulse/cache/cj/doc-a.html\n"
        "CJ,2026-12-23,https://own,"
        "data/raw/rolling/spot8/cj_hist/cache/sina/doc-b.html\n",
        encoding="utf-8",
    )
    first = run_collect(root, out, cache, seed, accepted, returns)
    first_quotes = read_csv(out / "quotes.csv")
    first_refs = read_csv(out / "references.csv")
    assert first["quotes_rows"] == 1
    assert [row["trade_date"] for row in first_quotes] == ["2026-12-23"]
    assert any("accepted_rows" in row["reason"] for row in first_refs)

    second = run_collect(root, out, cache, seed, accepted, returns)
    assert second["quotes_rows"] == first["quotes_rows"] == 1
    assert read_csv(out / "quotes.csv") == first_quotes
    assert read_csv(out / "references.csv") == first_refs


def test_collect_infers_project_root_from_explicit_out_dir(tmp_path: Path) -> None:
    root, out, cache, sina, _jqka, seed, accepted, returns = make_env(tmp_path)
    (sina / "doc-a.html").write_text(
        sina_cj_html(
            "现货方面，河北一级灰枣现货价格4.50元/公斤",
            pub="2026-12-22T10:00:00+08:00",
        ),
        encoding="utf-8",
    )
    write_seed(seed, [sina_url("2026-12-22", "doc-a")])
    audit = cjh.collect(
        out_dir=out,
        cache_dir=cache,
        seed_path=seed,
        accepted_path=accepted,
        returns_path=returns,
        delay=0,
    )
    assert audit["quotes_rows"] == 1
    quotes = read_csv(out / "quotes.csv")
    assert quotes[0]["evidence"] == (
        "data/raw/rolling/spot8/cj_hist/cache/sina/doc-a.html"
    )
    assert (root / quotes[0]["evidence"]).exists()


def test_discover_queries_cover_years_months_quarters_and_sources() -> None:
    queries = cjh.build_discover_queries(2024, 2026)
    joined = "\n".join(queries)
    for year in ("2024", "2025", "2026"):
        assert f"{year}年1月" in joined
        assert f"{year}年12月" in joined
        assert f"{year}年第1季度" in joined
        assert f"{year}年第4季度" in joined
    assert "site:finance.sina.com.cn" in joined
    assert "site:10jqka.com.cn" in joined
    assert "河北一级灰枣现货价格" in joined
    assert "华泰期货果蔬品日报" in joined


def test_discover_extracts_dedupes_merges_and_preserves_seed(tmp_path: Path) -> None:
    new_sina_fm = sina_url("2026-12-22", "doc-new1", "fmnews")
    new_sina_roll = sina_url("2024-11-28", "doc-new2", "roll")
    new_sina_rese = sina_url("2025-04-18", "doc-new3", "rese")
    new_jqka = jqka_desktop_url("20261223", "800001")
    new_mobile = jqka_mobile_url("800002")
    existing_sina = sina_url("2026-12-01", "doc-existing", "fmnews")
    existing_jqka = jqka_mobile_url("800003")
    search_html = (
        "<html><body>"
        f'<a data-mdurl="{new_sina_fm}">a</a>'
        f'<a data-mdurl="{new_sina_roll}">b</a>'
        f'<a data-mdurl="{new_sina_rese}">c</a>'
        f'<a data-mdurl="{new_jqka}">d</a>'
        f'<a data-mdurl="{new_mobile}">e</a>'
        f'<a data-mdurl="{new_sina_fm}">dup</a>'
        f'<a data-mdurl="{existing_sina}">old</a>'
        f'<a data-mdurl="{existing_jqka}">old2</a>'
        '<a data-mdurl="https://example.com/money/future/2026-12-22/doc-x.shtml">x</a>'
        '<a data-mdurl="https://finance.sina.com.cn/money/future/foo.html">y</a>'
        '<a data-mdurl="https://news.10jqka.com.cn/20261222/c123.html">z</a>'
        '<a href="https://finance.sina.com.cn/money/future/fmnews/2026-12-22/doc-nohref.shtml">no</a>'
        "</body></html>"
    )

    class DiscoverSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            return FakeResponse(200, search_html)

    seed = tmp_path / "config" / "spot8_seeds" / "cj_hist.txt"
    write_seed(
        seed,
        [
            "# keep this comment",
            existing_sina,
            existing_jqka,
        ],
    )
    session = DiscoverSession()
    stats = cjh.discover_urls(
        start_year=2026,
        end_year=2026,
        delay=0,
        seed_path=seed,
        session=session,
    )
    assert session.trust_env is False
    assert session.calls
    assert all(url.startswith("https://www.so.com/s?") for url in session.calls)
    first_qs = urllib.parse.parse_qs(urllib.parse.urlparse(session.calls[0]).query)
    assert first_qs["pn"] == ["1"]
    assert "河北一级灰枣现货价格" in first_qs["q"][0]
    assert "site:finance.sina.com.cn" in first_qs["q"][0]
    assert any(
        "site:10jqka.com.cn" in urllib.parse.parse_qs(
            urllib.parse.urlparse(call).query
        )["q"][0]
        for call in session.calls
    )
    assert stats["stopped"] is False
    assert stats["discovered_urls"] == [
        new_sina_fm,
        new_sina_roll,
        new_sina_rese,
        new_jqka,
        new_mobile,
        existing_sina,
        existing_jqka,
    ]
    assert stats["appended_urls"] == [
        new_sina_fm,
        new_sina_roll,
        new_sina_rese,
        new_jqka,
        new_mobile,
    ]
    assert stats["discovered"] == 7 and stats["appended"] == 5
    lines = seed.read_text(encoding="utf-8").splitlines()
    assert lines == [
        "# keep this comment",
        existing_sina,
        existing_jqka,
        new_sina_fm,
        new_sina_roll,
        new_sina_rese,
        new_jqka,
        new_mobile,
    ]

    # Re-running discovery must not duplicate already merged URLs.
    second = cjh.discover_urls(
        start_year=2026,
        end_year=2026,
        delay=0,
        seed_path=seed,
        session=DiscoverSession(),
    )
    assert second["appended"] == 0
    assert seed.read_text(encoding="utf-8").splitlines() == lines


@pytest.mark.parametrize("status", [403, 429, 451, 503])
def test_discover_stops_immediately_on_block_status(
    tmp_path: Path, status: int
) -> None:
    one_url = sina_url("2026-12-22", "doc-first", "fmnews")

    class BlockSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            if len(self.calls) == 1:
                return FakeResponse(
                    200, f'<a data-mdurl="{one_url}">x</a>'
                )
            return FakeResponse(status, "blocked")

    seed = tmp_path / "seeds.txt"
    session = BlockSession()
    stats = cjh.discover_urls(
        start_year=2026,
        end_year=2026,
        delay=0,
        seed_path=seed,
        session=session,
    )
    assert len(session.calls) == 2
    assert stats["stopped"] is True
    assert str(status) in stats["stop_reason"]
    assert one_url in seed.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "challenge", ["captcha", "安全验证", "验证码", "antispider"]
)
def test_discover_stops_immediately_on_challenge_text(
    tmp_path: Path, challenge: str
) -> None:
    class ChallengeSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            return FakeResponse(200, f"<html>{challenge}</html>")

    seed = tmp_path / "seeds.txt"
    session = ChallengeSession()
    stats = cjh.discover_urls(
        start_year=2026,
        end_year=2026,
        delay=0,
        seed_path=seed,
        session=session,
    )
    assert len(session.calls) == 1
    assert stats["stopped"] is True
    assert not seed.exists()


def test_cache_path_routes_sina_and_10jqka(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    assert cjh.cache_path(sina_url(), cache) == (
        cache / "sina" / "doc-inkeypiy2629350.html"
    )
    assert cjh.cache_path(
        jqka_desktop_url("20261222", "674039168"), cache
    ) == (cache / "10jqka" / "c674039168.html")
    assert cjh.cache_path(
        jqka_mobile_url("674039168"), cache
    ) == (cache / "10jqka" / "m674039168_futures.html")
    with pytest.raises(ValueError):
        cjh.cache_path("https://example.com/a.shtml", cache)


def test_fetch_missing_utf8_gb18030_routing_and_skip_cached(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    url_sina = sina_url("2026-12-22", "doc-f1")
    url_jqka = jqka_desktop_url("20261223", "900001")
    url_mobile = jqka_mobile_url("900002")

    class FetchSession:
        def __init__(self, responses: dict[str, FakeResponse]) -> None:
            self.responses = responses
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            return self.responses[url]

    session = FetchSession(
        {
            url_sina: FakeResponse(
                200, "<html><body>华泰期货 红枣 元/公斤</body></html>".encode("utf-8")
            ),
            url_jqka: FakeResponse(
                200,
                "<html><body>华泰期货 河北一级灰枣</body></html>".encode("gb18030"),
            ),
            url_mobile: FakeResponse(
                200, "<html><body>华泰期货 移动版</body></html>".encode("utf-8")
            ),
        }
    )
    fetched, errors = cjh.fetch_missing(
        [url_sina, url_jqka, url_mobile],
        cache_dir=cache,
        delay=0,
        session=session,
    )
    assert fetched == 3 and errors == []
    assert session.trust_env is False
    assert session.calls == [url_sina, url_jqka, url_mobile]
    assert "华泰期货" in (cache / "sina" / "doc-f1.html").read_text(encoding="utf-8")
    assert "河北一级灰枣" in (cache / "10jqka" / "c900001.html").read_text(
        encoding="utf-8"
    )
    assert "移动版" in (cache / "10jqka" / "m900002_futures.html").read_text(
        encoding="utf-8"
    )

    # Existing cache files are skipped without any request.
    skip_session = FetchSession(
        {url_sina: FakeResponse(200, b"should not overwrite")}
    )
    fetched2, errors2 = cjh.fetch_missing(
        [url_sina], cache_dir=cache, delay=0, session=skip_session
    )
    assert fetched2 == 0 and errors2 == []
    assert skip_session.calls == []


@pytest.mark.parametrize("status", [403, 429, 451, 503])
def test_fetch_stops_immediately_on_block_status(tmp_path: Path, status: int) -> None:
    cache = tmp_path / "cache"
    first = sina_url("2026-12-22", "doc-block")
    second = sina_url("2026-12-23", "doc-after")

    class BlockFetchSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            if url == first:
                return FakeResponse(status, b"forbidden")
            return FakeResponse(200, b"<html>ok</html>")

    session = BlockFetchSession()
    fetched, errors = cjh.fetch_missing(
        [first, second], cache_dir=cache, delay=0, session=session
    )
    assert fetched == 0
    assert session.calls == [first]
    assert any(str(status) in error for error in errors)
    assert not (cache / "sina" / "doc-block.html").exists()
    assert not (cache / "sina" / "doc-after.html").exists()


@pytest.mark.parametrize(
    "challenge", ["captcha", "安全验证", "验证码", "antispider"]
)
def test_fetch_stops_immediately_on_challenge_text(
    tmp_path: Path, challenge: str
) -> None:
    cache = tmp_path / "cache"
    first = sina_url("2026-12-22", "doc-challenge")
    second = sina_url("2026-12-23", "doc-after")

    class ChallengeFetchSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            if url == first:
                return FakeResponse(200, f"<html>{challenge}</html>")
            return FakeResponse(200, b"<html>ok</html>")

    session = ChallengeFetchSession()
    fetched, errors = cjh.fetch_missing(
        [first, second], cache_dir=cache, delay=0, session=session
    )
    assert fetched == 0
    assert session.calls == [first]
    assert any("blocked challenge" in error for error in errors)
    assert not (cache / "sina" / "doc-challenge.html").exists()
    assert not (cache / "sina" / "doc-after.html").exists()
