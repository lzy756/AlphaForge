"""Focused offline unit tests for scripts/spot8_ao_smm.py (suffix ao_smm)."""

from __future__ import annotations

import csv
import datetime as dt
import json
import sys
import urllib.parse
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import spot8_ao_smm as ao  # noqa: E402

TERMS = [
    "SMM氧化铝指数",
    "山西氧化铝",
    "多地氧化铝指数",
    "氧化铝现货指数",
    "SMM山西氧化铝指数",
]


def pub_ts(ts: str) -> int:
    parsed = dt.datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=ao.CHINA_TZ)
    return int(parsed.timestamp())


def make_item(
    ts: str,
    title: str,
    profile: str,
    nid: str = "N1",
) -> dict:
    return {
        "newsId": nid,
        "pubDate": pub_ts(ts),
        "title": title,
        "profile": profile,
    }


def make_project(tmp_path: Path) -> dict[str, Path]:
    root = tmp_path
    out = root / "data" / "raw" / "rolling" / "spot8" / "ao_smm"
    paths = {
        "root": root,
        "out": out,
        "cache": out / "cache",
        "search": out / "cache" / "search",
        "detail": out / "cache" / "detail",
        "web": out / "cache" / "web",
        "prev": root / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv",
        "returns": root / "data" / "processed" / "rolling" / "real_returns.parquet",
        "seed": root / "config" / "spot8_seeds" / "ao_smm.txt",
    }
    for key in ("search", "detail", "web"):
        paths[key].mkdir(parents=True, exist_ok=True)
    paths["prev"].parent.mkdir(parents=True, exist_ok=True)
    paths["returns"].parent.mkdir(parents=True, exist_ok=True)
    paths["seed"].parent.mkdir(parents=True, exist_ok=True)
    return paths


def write_calendar(path: Path, dates: list[str]) -> None:
    pd.DataFrame({"symbol": ["ao"] * len(dates), "trade_date": dates}).to_parquet(
        path, index=False
    )


def write_accepted(path: Path, rows: list[tuple[str, str, str]]) -> None:
    lines = ["symbol,trade_date,evidence"]
    for symbol, trade_date, evidence in rows:
        lines.append(f"{symbol},{trade_date},{evidence}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_search_page(
    path: Path,
    items: list[dict],
    length: int | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "props": {
            "pageProps": {
                "searchListProps": {
                    "newsListList": items,
                    "length": len(items) if length is None else length,
                }
            }
        }
    }
    path.write_text(
        '<script id="__NEXT_DATA__" type="application/json">'
        + json.dumps(data, ensure_ascii=False)
        + "</script>",
        encoding="utf-8",
    )


def smm_detail_html(
    title: str,
    body: str,
    *,
    visible_time: str | None = "2026-12-23 16:10:00",
    pub_timestamp: int | None = None,
) -> str:
    origin = (
        f'<div class="detail_origin__x"><span>来源：SMM</span> {visible_time}</div>'
        if visible_time
        else ""
    )
    script = ""
    if pub_timestamp is not None:
        script = (
            '<script id="__NEXT_DATA__" type="application/json">'
            + json.dumps(
                {"props": {"pageProps": {"newsDetail": {"pubTimestamp": pub_timestamp}}}},
                ensure_ascii=False,
            )
            + "</script>"
        )
    return f"""<!DOCTYPE html>
<html><head><title>{title}_有色快讯-上海有色网</title></head>
<body>
<div class="wrapper-left-content">
  <div class="detail_title__x">{title}</div>
  {origin}
  <div class="detail_newsLiveDetailContent__x">
    <div class="detail_newsLiveDetailContentText__x"><span>{body}</span></div>
  </div>
</div>
{script}
</body></html>"""


def web_html(
    *,
    title: str,
    body: str,
    publish_time: str | None,
    canonical: str | None = None,
    content_class: str = "article-body",
    time_class: str = "publish-time",
) -> str:
    canonical_tag = (
        f'<link rel="canonical" href="{canonical}">' if canonical else ""
    )
    time_tag = (
        f'<div class="{time_class}">{publish_time}</div>' if publish_time else ""
    )
    return f"""<!DOCTYPE html>
<html><head><title>{title}_同花顺财经</title>{canonical_tag}</head>
<body>
<h1>{title}</h1>
{time_tag}
<div class="{content_class}">{body}</div>
</body></html>"""


class FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        text: str = "",
        content: bytes | None = None,
    ) -> None:
        self.status_code = status_code
        self.text = text
        self.content = content if content is not None else text.encode("utf-8")


class FakeSession:
    def __init__(self, responses: list) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, float | None]] = []
        self.trust_env = True
        self.headers: dict[str, str] = {}

    def get(self, url: str, timeout: float | None = None):
        self.calls.append((url, timeout))
        if not self.responses:
            raise AssertionError(f"unexpected request: {url}")
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def test_benchmark_terms_and_default_paths() -> None:
    assert ao.BENCH == {
        "symbol": "ao",
        "unit": "CNY/t",
        "grade": "氧化铝现货（SMM山西氧化铝指数）",
        "location": "山西",
        "tax": "未注明（来源未明示）",
        "source": "SMM_live_flash_search",
    }
    assert ao.TERMS == TERMS
    assert ao.OUT == ROOT / "data" / "raw" / "rolling" / "spot8" / "ao_smm"
    assert ao.CACHE == ao.OUT / "cache"
    assert ao.SEARCH_CACHE == ao.CACHE / "search"
    assert ao.DETAIL_CACHE == ao.CACHE / "detail"
    assert ao.WEB_CACHE == ao.CACHE / "web"
    assert ao.SEED_FILE == ROOT / "config" / "spot8_seeds" / "ao_smm.txt"
    assert ao.PREV_ACCEPTED == (
        ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
    )
    assert ao.REAL_RETURNS == ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
    assert ao.CUTOFF == dt.time(18, 0, 0)


def test_make_session_disables_environment_proxies() -> None:
    session = ao.make_session()
    try:
        assert session.trust_env is False
        assert "Mozilla" in session.headers.get("User-Agent", "")
    finally:
        session.close()


def test_parse_search_html_and_challenge_detection() -> None:
    items = [make_item("2026-12-23 16:10:00", "12月23日氧化铝", "12月23日SMM山西氧化铝指数报2659.75元/吨。", "A")]
    html = (
        '<script id="__NEXT_DATA__" type="application/json">'
        + json.dumps(
            {"props": {"pageProps": {"searchListProps": {"newsListList": items, "length": 12}}}},
            ensure_ascii=False,
        )
        + "</script>"
    )
    parsed = ao.parse_search_html(html)
    assert parsed["ok"] is True
    assert parsed["length"] == 12
    assert parsed["items"][0]["newsId"] == "A"

    assert ao.parse_search_html("<html>no next data</html>")["reason"] == "next_data_missing"
    challenge = ao.parse_search_html("<html>请完成验证码后继续访问</html>")
    assert challenge["ok"] is False
    assert challenge["reason"] == "challenge_page"


def test_parse_item_accepts_shanxi_index_not_composite() -> None:
    item = make_item(
        "2026-12-23 16:10:00",
        "12月23日氧化铝现货指数全线上涨",
        "12月23日SMM氧化铝指数报2641.03元/吨；"
        "SMM山东氧化铝指数报2626.51元/吨；"
        "<em>SMM</em><em>山</em><em>西</em><em>氧</em><em>化</em><em>铝</em>"
        "<em>指</em><em>数</em>报2659.75元/吨。",
    )
    parsed = ao.parse_item(
        item,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )
    assert parsed["ok"] is True
    assert parsed["price"] == 2659.75
    observation = parsed["observation"]
    assert observation == {
        "symbol": "ao",
        "trade_date": "2026-12-23",
        "spot_price": "2659.75",
        "unit": "CNY/t",
        "published_at": "2026-12-23 16:10:00",
        "source": "SMM_live_flash_search",
        "url": "https://news.smm.cn/live/detail/N1",
        "grade": "氧化铝现货（SMM山西氧化铝指数）",
        "location": "山西",
        "tax": "未注明（来源未明示）",
        "evidence": "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
    }


def test_parse_item_year_mismatch_routed_with_explicit_reason() -> None:
    item = make_item(
        "2026-02-04 16:00:00",
        "2025年2月4日氧化铝现货指数",
        "2025年2月4日SMM山西氧化铝指数报2659.75元/吨。",
    )
    parsed = ao.parse_item(
        item,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )
    assert parsed["ok"] is False
    assert parsed["reason"] == "explicit_year_mismatch"
    assert parsed["trade_date"] == "2026-02-04"

    body_typo = make_item(
        "2026-02-04 16:00:00",
        "氧化铝现货指数",
        "2025年2月4日SMM山西氧化铝指数报2659.75元/吨。",
    )
    parsed2 = ao.parse_item(
        body_typo,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )
    assert parsed2["reason"] == "explicit_year_mismatch"

    ok_year = make_item(
        "2026-02-04 16:00:00",
        "2026年2月4日氧化铝现货指数",
        "2026年2月4日SMM山西氧化铝指数报2659.75元/吨。",
    )
    assert ao.parse_item(
        ok_year,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )["ok"] is True


def test_parse_item_requires_explicit_date_and_checks_month_day() -> None:
    evidence = "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html"
    missing = make_item(
        "2026-12-23 16:00:00",
        "氧化铝现货指数上涨",
        "SMM山西氧化铝指数报2659.75元/吨。",
    )
    assert ao.parse_item(missing, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25))[
        "reason"
    ] == "missing_explicit_date"

    title_wrong = make_item(
        "2026-12-23 16:00:00",
        "12月22日氧化铝现货指数",
        "12月23日SMM山西氧化铝指数报2659.75元/吨。",
    )
    assert ao.parse_item(
        title_wrong, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25)
    )["reason"] == "title_date_mismatch"

    profile_wrong = make_item(
        "2026-12-23 16:00:00",
        "12月23日氧化铝现货指数",
        "12月22日SMM山西氧化铝指数报2659.75元/吨。",
    )
    assert ao.parse_item(
        profile_wrong, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25)
    )["reason"] == "profile_date_mismatch"


@pytest.mark.parametrize(
    "term",
    [
        "昨日",
        "上周",
        "前日",
        "周度",
        "上周五",
        "月均",
        "年度",
        "预测",
        "预计",
        "累计",
        "平均",
        "本周四",
        "较上周四",
    ],
)
def test_parse_item_rejects_stale_wording(term: str) -> None:
    item = make_item(
        "2026-12-23 16:00:00",
        "12月23日氧化铝现货",
        f"12月23日SMM山西氧化铝指数报2659.75元/吨，{term}数据。",
    )
    parsed = ao.parse_item(
        item,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )
    assert parsed["ok"] is False
    assert parsed["reason"] == "stale_or_weekly_wording"


def test_parse_item_stale_in_title_rejected() -> None:
    item = make_item(
        "2026-12-23 16:00:00",
        "上周五氧化铝现货指数",
        "12月23日SMM山西氧化铝指数报2659.75元/吨。",
    )
    parsed = ao.parse_item(
        item,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )
    assert parsed["reason"] == "stale_or_weekly_wording"


@pytest.mark.parametrize("price", [999.99, 10000.01])
def test_parse_item_rejects_out_of_range_prices(price: float) -> None:
    item = make_item(
        "2026-12-23 16:00:00",
        "12月23日氧化铝现货",
        f"12月23日SMM山西氧化铝指数报{price}元/吨。",
    )
    parsed = ao.parse_item(
        item,
        "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
    )
    assert parsed["ok"] is False
    assert parsed["reason"] == "price_out_of_range"
    assert parsed["price"] == price


def test_parse_item_cutoff_is_inclusive_at_1800_and_rejects_after() -> None:
    evidence = "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html"
    body = "12月23日SMM山西氧化铝指数报2659.75元/吨。"
    at_cutoff = make_item("2026-12-23 18:00:00", "12月23日氧化铝现货", body)
    assert ao.parse_item(
        at_cutoff, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25)
    )["ok"] is True
    after = make_item("2026-12-23 18:00:01", "12月23日氧化铝现货", body)
    parsed = ao.parse_item(
        after, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25)
    )
    assert parsed["ok"] is False
    assert parsed["reason"] == "published_after_1800"
    assert parsed["price"] == 2659.75


def test_parse_item_window_and_missing_index() -> None:
    evidence = "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html"
    old = make_item(
        "2023-12-29 16:00:00",
        "12月29日氧化铝现货",
        "12月29日SMM山西氧化铝指数报2659.75元/吨。",
    )
    assert ao.parse_item(old, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25))[
        "reason"
    ] == "outside_target_window"
    national = make_item(
        "2026-12-23 16:00:00",
        "12月23日氧化铝现货",
        "12月23日SMM氧化铝指数报2641.03元/吨。",
    )
    assert ao.parse_item(
        national, evidence, dt.date(2024, 1, 1), dt.date(2026, 12, 25)
    )["reason"] == "missing_smm_shanxi_index"


def test_detail_candidate_filter() -> None:
    approved = {"2026-12-22"}
    min_date = dt.date(2024, 1, 1)
    max_date = dt.date(2026, 12, 25)
    valid = make_item(
        "2026-12-23 16:00:00",
        "12月23日氧化铝现货指数上涨",
        "12月23日SMM氧化铝指数报2641.03元/吨。",
        "A",
    )
    assert ao.is_detail_candidate(valid, approved, min_date, max_date) is True

    shanxi = make_item(
        "2026-12-23 18:00:00",
        "12月23日山西地区报价",
        "12月23日...",
        "B",
    )
    assert ao.is_detail_candidate(shanxi, approved, min_date, max_date) is True

    unrelated = make_item("2026-12-23 16:00:00", "12月23日铝锭价格", "铝锭", "C")
    assert ao.is_detail_candidate(unrelated, approved, min_date, max_date) is False

    for term in ("本周四", "较上周四", "升水", "贴水"):
        basis = make_item(
            "2026-12-23 16:00:00",
            f"{term}氧化铝现货",
            f"12月23日SMM山西氧化铝指数报2659.75元/吨，{term}。",
            "D",
        )
        assert ao.is_detail_candidate(basis, approved, min_date, max_date) is False

    late = make_item(
        "2026-12-23 18:00:01",
        "12月23日氧化铝现货",
        "12月23日SMM氧化铝指数报2641.03元/吨。",
        "E",
    )
    assert ao.is_detail_candidate(late, approved, min_date, max_date) is False

    approved_item = make_item(
        "2026-12-22 16:00:00",
        "12月22日氧化铝现货",
        "12月22日SMM氧化铝指数报2641.03元/吨。",
        "F",
    )
    assert ao.is_detail_candidate(approved_item, approved, min_date, max_date) is False

    outside = make_item(
        "2023-12-29 16:00:00",
        "12月29日氧化铝现货",
        "12月29日SMM氧化铝指数报2641.03元/吨。",
        "G",
    )
    assert ao.is_detail_candidate(outside, approved, min_date, max_date) is False


def test_parse_smm_detail_visible_and_pubtimestamp_and_merge_truncated_profile(
    tmp_path: Path,
) -> None:
    visible_html = smm_detail_html(
        "SMM氧化铝现货指数全线上涨",
        "氧化铝现货：12月23日SMM氧化铝指数报2641.03元/吨；"
        "SMM山西氧化铝指数报2659.75元/吨。",
        visible_time="2026-12-23 16:10:00",
    )
    parsed = ao.parse_smm_detail_html(visible_html, nid="N1")
    assert parsed["ok"] is True
    assert parsed["published_dt"] == dt.datetime(2026, 12, 23, 16, 10, 0)
    assert "SMM山西氧化铝指数报2659.75元/吨" in parsed["body"]

    unix_html = smm_detail_html(
        "SMM氧化铝现货指数全线上涨",
        "12月23日SMM山西氧化铝指数报2659.75元/吨。",
        visible_time=None,
        pub_timestamp=pub_ts("2026-12-23 16:10:00"),
    )
    parsed_unix = ao.parse_smm_detail_html(unix_html, nid="N2")
    assert parsed_unix["ok"] is True
    assert parsed_unix["published_dt"] == dt.datetime(2026, 12, 23, 16, 10, 0)

    paths = make_project(tmp_path)
    write_calendar(paths["returns"], ["2026-12-23"])
    truncated = make_item(
        "2026-12-23 16:10:00",
        "12月23日氧化铝现货指数上涨",
        "氧化铝现货：12月23日SMM氧化铝指数报2641.03元/吨；"
        "SMM山东氧化铝指数报2626.51元/吨；",
        "N1",
    )
    write_search_page(paths["search"] / "SMM氧化铝指数" / "p001.html", [truncated])
    (paths["detail"] / "N1.html").write_text(visible_html, encoding="utf-8")
    result = ao.build(
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
        root=tmp_path,
    )
    assert len(result["quotes"]) == 1
    quote = result["quotes"][0]
    assert quote["trade_date"] == "2026-12-23"
    assert quote["spot_price"] == "2659.75"
    assert quote["evidence"] == "data/raw/rolling/spot8/ao_smm/cache/detail/N1.html"
    ao.validate(result["quotes"], result["approved"], root=tmp_path)


def test_build_offline_filters_approved_calendar_conflicts_and_own_prefix(
    tmp_path: Path,
) -> None:
    paths = make_project(tmp_path)
    write_calendar(
        paths["returns"], ["2026-12-21", "2026-12-22", "2026-12-23"]
    )
    write_accepted(
        paths["prev"],
        [
            ("ao", "2026-12-22", "data/raw/rolling/spot8/other/cache/x.html"),
            (
                "ao",
                "2026-12-21",
                "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
            ),
            ("b", "2026-12-23", "data/raw/rolling/spot8/other/cache/b.html"),
        ],
    )
    items = [
        make_item(
            "2026-12-21 11:00:00",
            "12月21日氧化铝现货",
            "12月21日SMM山西氧化铝指数报2654.74元/吨。",
            "A",
        ),
        make_item(
            "2026-12-22 11:00:00",
            "12月22日氧化铝现货",
            "12月22日SMM山西氧化铝指数报2650.00元/吨。",
            "B",
        ),
        make_item(
            "2026-12-23 11:00:00",
            "12月23日氧化铝现货",
            "12月23日SMM山西氧化铝指数报2659.75元/吨。",
            "C",
        ),
        make_item(
            "2026-12-23 12:00:00",
            "12月23日氧化铝现货",
            "12月23日SMM山西氧化铝指数报2660.75元/吨。",
            "D",
        ),
        make_item(
            "2026-12-24 11:00:00",
            "12月24日氧化铝现货",
            "12月24日SMM山西氧化铝指数报2661.25元/吨。",
            "E",
        ),
    ]
    write_search_page(paths["search"] / "term" / "p001.html", items)
    result = ao.build(
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
        root=tmp_path,
    )
    assert [row["trade_date"] for row in result["quotes"]] == ["2026-12-21"]
    assert result["quotes"][0]["spot_price"] == "2654.74"
    assert result["approved"] == {"2026-12-22"}
    assert result["calendar"] == {"2026-12-21", "2026-12-22", "2026-12-23"}
    assert result["quotes"][0]["evidence"].startswith(ao.OWN_PREFIX)
    reasons = result["reference_reasons"]
    assert reasons.get("conflicting_same_day_values") == 2
    assert reasons.get("not_trading_day") == 1
    assert not any(
        row["trade_date"] == "2026-12-22" for row in result["references"]
    )
    conflicts = [
        row
        for row in result["references"]
        if row["reason"] == "conflicting_same_day_values"
    ]
    assert {row["spot_price"] for row in conflicts} == {"2659.75", "2660.75"}
    for row in result["quotes"] + result["references"]:
        assert row["evidence"].startswith(ao.OWN_PREFIX)
        assert "\\" not in row["evidence"]
    ao.validate(result["quotes"], result["approved"], root=tmp_path)


def test_build_web_cache_strict_date_time_and_price(tmp_path: Path) -> None:
    paths = make_project(tmp_path)
    write_calendar(paths["returns"], ["2026-12-23", "2026-12-24", "2026-12-25"])
    (paths["web"] / "10jqka_ok.html").write_text(
        web_html(
            title="12月25日氧化铝现货指数上涨",
            body="12月25日SMM山西氧化铝指数报2659.75元/吨。",
            publish_time="2026-12-25 16:10:00",
            canonical="https://news.10jqka.com.cn/20261225/c683291281.shtml",
        ),
        encoding="utf-8",
    )
    (paths["web"] / "eastmoney_late.html").write_text(
        web_html(
            title="12月24日氧化铝现货指数上涨",
            body="12月24日SMM山西氧化铝指数报2650.00元/吨。",
            publish_time="2026-12-24 18:00:01",
            canonical="https://qhweb.eastmoney.com/news/202612243963364676.html",
        ),
        encoding="utf-8",
    )
    (paths["web"] / "eastmoney_typo.html").write_text(
        web_html(
            title="12月23日氧化铝现货指数上涨",
            body="2025年12月23日SMM山西氧化铝指数报2659.75元/吨。",
            publish_time="2026-12-23 16:00:00",
            canonical="https://qhweb.eastmoney.com/news/202612233963364676.html",
        ),
        encoding="utf-8",
    )
    (paths["web"] / "eastmoney_nodate.html").write_text(
        web_html(
            title="氧化铝现货指数上涨",
            body="SMM山西氧化铝指数报2659.75元/吨。",
            publish_time="2026-12-23 15:00:00",
            canonical="https://qhweb.eastmoney.com/news/202612233963364677.html",
        ),
        encoding="utf-8",
    )
    result = ao.build(
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
        root=tmp_path,
    )
    assert len(result["quotes"]) == 1
    quote = result["quotes"][0]
    assert quote["trade_date"] == "2026-12-25"
    assert quote["spot_price"] == "2659.75"
    assert quote["source"] == "SMM_10jqka_republish"
    assert quote["url"] == "https://news.10jqka.com.cn/20261225/c683291281.shtml"
    assert quote["evidence"] == "data/raw/rolling/spot8/ao_smm/cache/web/10jqka_ok.html"
    assert any(
        row["trade_date"] == "2026-12-24" and row["reason"] == "published_after_1800"
        for row in result["references"]
    )
    assert any(
        row["trade_date"] == "2026-12-23" and row["reason"] == "explicit_year_mismatch"
        for row in result["references"]
    )
    assert any(
        row["reason"] == "missing_explicit_date" for row in result["references"]
    )
    ao.validate(result["quotes"], result["approved"], root=tmp_path)


def test_load_approved_and_calendar(tmp_path: Path) -> None:
    accepted = tmp_path / "accepted.csv"
    write_accepted(
        accepted,
        [
            ("ao", "2026-12-22", "data/raw/rolling/spot8/other/cache/x.html"),
            ("ao", "2026-12-21", "data/raw/rolling/spot8/ao_smm/cache/x.html"),
            ("b", "2026-12-20", "data/raw/rolling/spot8/other/cache/b.html"),
        ],
    )
    assert ao.load_approved_dates(accepted, root=tmp_path) == {"2026-12-22"}
    assert ao.load_approved_dates(tmp_path / "missing.csv", root=tmp_path) == set()

    returns = tmp_path / "returns.parquet"
    write_calendar(returns, ["2023-12-29", "2024-01-02", "2026-12-25"])
    calendar = ao.load_calendar(
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
        returns,
        root=tmp_path,
    )
    assert calendar == {"2024-01-02", "2026-12-25"}
    assert ao.load_calendar(
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
        tmp_path / "missing.parquet",
        root=tmp_path,
    ) == set()


def test_fetch_term_url_cache_stops_on_blocks_and_challenge(tmp_path: Path) -> None:
    search_root = tmp_path / "data" / "raw" / "rolling" / "spot8" / "ao_smm" / "cache" / "search"
    items = [
        make_item(
            "2026-12-23 16:10:00",
            "12月23日氧化铝现货指数",
            "12月23日SMM山西氧化铝指数报2659.75元/吨。",
            "A",
        )
    ]
    valid_html = (
        '<script id="__NEXT_DATA__" type="application/json">'
        + json.dumps(
            {"props": {"pageProps": {"searchListProps": {"newsListList": items, "length": 1}}}},
            ensure_ascii=False,
        )
        + "</script>"
    )
    fake = FakeSession([FakeResponse(200, valid_html)])
    result = ao.fetch_term(
        "SMM氧化铝指数",
        max_pages=5,
        min_date=dt.date(2024, 1, 1),
        delay=0,
        search_root=search_root,
        session=fake,
    )
    assert result["pages_live"] == 1
    assert result["pages_cached"] == 0
    assert result["stop"] == "last_page"
    assert result["blocked"] is False
    assert len(fake.calls) == 1
    called_url = fake.calls[0][0]
    assert called_url.startswith("https://news.smm.cn/search?")
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(called_url).query)
    assert query == {
        "keywords": ["SMM氧化铝指数"],
        "type": ["94"],
        "field": ["7"],
        "page": ["1"],
    }
    cache_file = search_root / "SMM氧化铝指数" / "p001.html"
    assert cache_file.exists()

    cached_fake = FakeSession([])
    cached = ao.fetch_term(
        "SMM氧化铝指数",
        max_pages=5,
        min_date=dt.date(2024, 1, 1),
        delay=0,
        search_root=search_root,
        session=cached_fake,
    )
    assert cached["pages_cached"] == 1
    assert cached["pages_live"] == 0
    assert cached_fake.calls == []

    for status in (403, 429, 451, 503):
        blocked_root = tmp_path / f"blocked_{status}"
        blocked_fake = FakeSession([FakeResponse(status, "denied")])
        blocked = ao.fetch_term(
            "SMM氧化铝指数",
            max_pages=5,
            min_date=dt.date(2024, 1, 1),
            delay=0,
            search_root=blocked_root,
            session=blocked_fake,
        )
        assert blocked["blocked"] is True
        assert blocked["stop"] == f"http_{status}"
        assert blocked["pages_live"] == 0
        assert not (blocked_root / "SMM氧化铝指数" / "p001.html").exists()

    challenge_root = tmp_path / "challenge"
    challenge_fake = FakeSession([FakeResponse(200, "<html>请完成验证码</html>")])
    challenge = ao.fetch_term(
        "SMM氧化铝指数",
        max_pages=5,
        min_date=dt.date(2024, 1, 1),
        delay=0,
        search_root=challenge_root,
        session=challenge_fake,
    )
    assert challenge["blocked"] is True
    assert challenge["stop"] == "challenge_page"
    assert not (challenge_root / "SMM氧化铝指数" / "p001.html").exists()

    multi_root = tmp_path / "multi"
    multi_fake = FakeSession([FakeResponse(403, "denied")])
    results = ao.fetch_search_terms(
        ["SMM氧化铝指数", "山西氧化铝"],
        max_pages=5,
        min_date=dt.date(2024, 1, 1),
        delay=0,
        search_root=multi_root,
        session=multi_fake,
    )
    assert len(results) == 1
    assert len(multi_fake.calls) == 1


def test_fetch_term_stops_at_min_date_and_max_pages(tmp_path: Path) -> None:
    search_root = tmp_path / "search"
    old_items = [
        make_item(
            "2023-12-29 16:10:00",
            "12月29日氧化铝现货",
            "12月29日SMM山西氧化铝指数报2659.75元/吨。",
            "OLD",
        )
    ]
    old_html = (
        '<script id="__NEXT_DATA__" type="application/json">'
        + json.dumps(
            {"props": {"pageProps": {"searchListProps": {"newsListList": old_items, "length": 100}}}},
            ensure_ascii=False,
        )
        + "</script>"
    )
    fake = FakeSession([FakeResponse(200, old_html)])
    result = ao.fetch_term(
        "SMM氧化铝指数",
        max_pages=5,
        min_date=dt.date(2024, 1, 1),
        delay=0,
        search_root=search_root,
        session=fake,
    )
    assert result["stop"] == "reached_min_date"
    assert result["pages_live"] == 1
    assert len(fake.calls) == 1


def test_fetch_detail_pages_filters_and_serial_caches(tmp_path: Path) -> None:
    paths = make_project(tmp_path)
    write_accepted(
        paths["prev"],
        [
            ("ao", "2026-12-22", "data/raw/rolling/spot8/other/cache/x.html"),
            (
                "ao",
                "2026-12-21",
                "data/raw/rolling/spot8/ao_smm/cache/search/term/p001.html",
            ),
        ],
    )
    items = [
        make_item(
            "2026-12-23 16:10:00",
            "12月23日氧化铝现货指数上涨",
            "12月23日SMM氧化铝指数报2641.03元/吨；",
            "GOOD",
        ),
        make_item(
            "2026-12-22 16:10:00",
            "12月22日氧化铝现货指数上涨",
            "12月22日SMM氧化铝指数报2641.03元/吨；",
            "APPROVED",
        ),
        make_item(
            "2026-12-21 16:10:00",
            "12月21日氧化铝现货指数上涨",
            "12月21日SMM氧化铝指数报2641.03元/吨；",
            "OWN",
        ),
        make_item(
            "2026-12-23 16:10:00",
            "基差日报：氧化铝现货升水",
            "12月23日SMM山西氧化铝指数报2659.75元/吨，升水27元/吨。",
            "BASIS",
        ),
        make_item(
            "2026-12-23 18:00:01",
            "12月23日氧化铝现货",
            "12月23日SMM山西氧化铝指数报2659.75元/吨。",
            "LATE",
        ),
        make_item(
            "2026-12-23 16:10:00",
            "12月23日铝锭价格",
            "铝锭报价。",
            "UNREL",
        ),
    ]
    write_search_page(paths["search"] / "term" / "p001.html", items)
    fake = FakeSession(
        [
            FakeResponse(
                200,
                smm_detail_html(
                    "SMM氧化铝现货指数全线上涨",
                    "12月23日SMM山西氧化铝指数报2659.75元/吨。",
                ),
            ),
            FakeResponse(
                200,
                smm_detail_html(
                    "SMM氧化铝现货指数全线上涨",
                    "12月21日SMM山西氧化铝指数报2654.74元/吨。",
                ),
            ),
        ]
    )
    result = ao.fetch_detail_pages(
        root=tmp_path,
        min_date=dt.date(2024, 1, 1),
        max_date=dt.date(2026, 12, 25),
        delay=0,
        session=fake,
    )
    assert result["candidates"] == 2
    assert result["fetched"] == 2
    assert result["cached"] == 0
    assert result["blocked"] is False
    assert [call[0] for call in fake.calls] == [
        "https://news.smm.cn/live/detail/GOOD",
        "https://news.smm.cn/live/detail/OWN",
    ]
    assert (paths["detail"] / "GOOD.html").exists()
    assert (paths["detail"] / "OWN.html").exists()
    assert not (paths["detail"] / "APPROVED.html").exists()
    assert not (paths["detail"] / "BASIS.html").exists()
    assert not (paths["detail"] / "LATE.html").exists()

    fake_cached = FakeSession([])
    again = ao.fetch_detail_pages(
        root=tmp_path,
        min_date=dt.date(2024, 1, 1),
        max_date=dt.date(2026, 12, 25),
        delay=0,
        session=fake_cached,
    )
    assert again["fetched"] == 0
    assert again["cached"] == 2
    assert fake_cached.calls == []

    (paths["detail"] / "GOOD.html").unlink()
    (paths["detail"] / "OWN.html").unlink()
    blocked_fake = FakeSession([FakeResponse(429, "too many")])
    blocked = ao.fetch_detail_pages(
        root=tmp_path,
        min_date=dt.date(2024, 1, 1),
        max_date=dt.date(2026, 12, 25),
        delay=0,
        session=blocked_fake,
    )
    assert blocked["blocked"] is True
    assert blocked["stop"] == "http_429"
    assert len(blocked_fake.calls) == 1
    assert not (paths["detail"] / "GOOD.html").exists()
    assert not (paths["detail"] / "OWN.html").exists()

    challenge_fake = FakeSession([FakeResponse(200, "<html>人机验证</html>")])
    challenge = ao.fetch_detail_pages(
        root=tmp_path,
        min_date=dt.date(2024, 1, 1),
        max_date=dt.date(2026, 12, 25),
        delay=0,
        session=challenge_fake,
    )
    assert challenge["blocked"] is True
    assert challenge["stop"] == "challenge_page"
    assert len(challenge_fake.calls) == 1
    assert not (paths["detail"] / "GOOD.html").exists()


def test_fetch_search_and_details_then_build_recovers_truncated_profile(
    tmp_path: Path,
) -> None:
    paths = make_project(tmp_path)
    write_calendar(paths["returns"], ["2026-12-23"])
    items = [
        make_item(
            "2026-12-23 16:10:00",
            "12月23日氧化铝现货指数上涨",
            "氧化铝现货：12月23日SMM氧化铝指数报2641.03元/吨；",
            "N1",
        )
    ]
    search_html = (
        '<script id="__NEXT_DATA__" type="application/json">'
        + json.dumps(
            {"props": {"pageProps": {"searchListProps": {"newsListList": items, "length": 1}}}},
            ensure_ascii=False,
        )
        + "</script>"
    )
    detail_html = smm_detail_html(
        "SMM氧化铝现货指数全线上涨",
        "氧化铝现货：12月23日SMM氧化铝指数报2641.03元/吨；"
        "SMM山西氧化铝指数报2659.75元/吨。",
    )
    fake = FakeSession([FakeResponse(200, search_html), FakeResponse(200, detail_html)])
    fetched = ao.fetch_search_and_details(
        terms=["SMM氧化铝指数"],
        max_pages=5,
        min_date=dt.date(2024, 1, 1),
        max_date=dt.date(2026, 12, 25),
        delay=0,
        root=tmp_path,
        session=fake,
    )
    assert len(fetched["fetches"]) == 1
    assert fetched["detail_fetch"]["fetched"] == 1
    assert (paths["detail"] / "N1.html").exists()
    assert [call[0] for call in fake.calls] == [
        "https://news.smm.cn/search?keywords=SMM%E6%B0%A7%E5%8C%96%E9%93%9D%E6%8C%87%E6%95%B0&type=94&field=7&page=1",
        "https://news.smm.cn/live/detail/N1",
    ]
    result = ao.build(
        dt.date(2024, 1, 1),
        dt.date(2026, 12, 25),
        root=tmp_path,
    )
    assert len(result["quotes"]) == 1
    assert result["quotes"][0]["spot_price"] == "2659.75"
    assert result["quotes"][0]["evidence"].endswith("cache/detail/N1.html")


def test_discover_queries_appends_unique_urls_and_stops_on_block(tmp_path: Path) -> None:
    seed_file = tmp_path / "config" / "spot8_seeds" / "ao_smm.txt"
    seed_file.parent.mkdir(parents=True, exist_ok=True)
    existing = "https://news.10jqka.com.cn/old.shtml"
    seed_file.write_text(f"# existing seeds\n{existing}\n", encoding="utf-8")
    first_html = """
    <html><body>
    <a href="https://news.10jqka.com.cn/20261223/c1.shtml">a</a>
    <a href="https://news.10jqka.com.cn/20261223/c1.shtml">dup</a>
    <a href="https://qhweb.eastmoney.com/news/2026122339.html">b</a>
    <a href="https://example.com/not-target">c</a>
    </body></html>
    """
    second_html = """
    <html><body>
    <a href="https://news.10jqka.com.cn/20261223/c1.shtml">dup</a>
    <a href="https://news.10jqka.com.cn/20261224/c2.shtml">d</a>
    </body></html>
    """
    fake = FakeSession([FakeResponse(200, first_html), FakeResponse(200, second_html)])
    result = ao.discover_seed_urls(
        seed_file=seed_file, delay=0, session=fake, root=tmp_path
    )
    assert result["blocked"] is False
    assert result["stop"] == "completed"
    assert len(fake.calls) == 2
    queries = [urllib.parse.parse_qs(urllib.parse.urlsplit(call[0]).query)["q"][0] for call in fake.calls]
    assert queries == ao.DISCOVER_QUERIES
    assert all(call[0].startswith("https://www.so.com/s?") for call in fake.calls)
    assert result["new_urls"] == [
        "https://news.10jqka.com.cn/20261223/c1.shtml",
        "https://qhweb.eastmoney.com/news/2026122339.html",
        "https://news.10jqka.com.cn/20261224/c2.shtml",
    ]
    lines = seed_file.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "# existing seeds"
    assert lines[1] == existing
    assert lines[2:] == result["new_urls"]

    blocked_seed = tmp_path / "blocked_seeds.txt"
    blocked_fake = FakeSession([FakeResponse(200, "<html>访问过于频繁</html>")])
    blocked = ao.discover_seed_urls(
        seed_file=blocked_seed, delay=0, session=blocked_fake, root=tmp_path
    )
    assert blocked["blocked"] is True
    assert blocked["stop"] == "challenge_page"
    assert len(blocked_fake.calls) == 1
    assert not blocked_seed.exists()

    status_seed = tmp_path / "status_seeds.txt"
    status_fake = FakeSession([FakeResponse(403, "forbidden")])
    status = ao.discover_seed_urls(
        seed_file=status_seed, delay=0, session=status_fake, root=tmp_path
    )
    assert status["blocked"] is True
    assert status["stop"] == "blocked_http_403"
    assert len(status_fake.calls) == 1
    assert not status_seed.exists()


def test_fetch_seed_pages_saves_web_cache_manifest_and_stops_on_block(
    tmp_path: Path,
) -> None:
    paths = make_project(tmp_path)
    urls = [
        "https://news.10jqka.com.cn/20261225/c1.shtml",
        "https://qhweb.eastmoney.com/news/2026122539.html",
        "https://news.10jqka.com.cn/20261224/c2.shtml",
    ]
    paths["seed"].write_text("\n".join(urls) + "\n", encoding="utf-8")
    valid_html = web_html(
        title="12月25日氧化铝现货指数上涨",
        body="12月25日SMM山西氧化铝指数报2659.75元/吨。",
        publish_time="2026-12-25 16:10:00",
        canonical=urls[0],
    )
    fake = FakeSession([FakeResponse(200, valid_html), FakeResponse(403, "denied")])
    result = ao.fetch_seed_pages(
        seed_file=paths["seed"],
        web_dir=paths["web"],
        delay=0,
        root=tmp_path,
        session=fake,
    )
    assert result["seed_urls"] == 3
    assert result["fetched"] == 1
    assert result["cached"] == 0
    assert result["blocked"] is True
    assert result["stop"] == "blocked_http_403"
    assert [call[0] for call in fake.calls] == urls[:2]
    web_files = sorted(paths["web"].glob("*.html"))
    assert len(web_files) == 1
    manifest = ao.load_web_manifest(paths["web"])
    assert manifest == {web_files[0].name: urls[0]}
    assert (paths["web"] / "manifest.json").exists()

    # Existing cache is reused; the second seed is attempted and blocked again.
    fake_again = FakeSession([FakeResponse(403, "denied again")])
    again = ao.fetch_seed_pages(
        seed_file=paths["seed"],
        web_dir=paths["web"],
        delay=0,
        root=tmp_path,
        session=fake_again,
    )
    assert again["cached"] == 1
    assert again["fetched"] == 0
    assert again["blocked"] is True
    assert [call[0] for call in fake_again.calls] == [urls[1]]


def test_main_cli_offline_end_to_end_and_idempotent(tmp_path: Path) -> None:
    paths = make_project(tmp_path)
    write_calendar(paths["returns"], ["2026-12-23", "2026-12-25"])
    write_accepted(paths["prev"], [])
    items = [
        make_item(
            "2026-12-23 16:10:00",
            "12月23日氧化铝现货指数上涨",
            "12月23日SMM氧化铝指数报2641.03元/吨；",
            "N1",
        ),
        make_item(
            "2026-12-25 17:00:00",
            "12月25日氧化铝现货指数上涨",
            "12月25日SMM山西氧化铝指数报2658.00元/吨。",
            "N2",
        ),
    ]
    write_search_page(paths["search"] / "SMM氧化铝指数" / "p001.html", items)
    (paths["detail"] / "N1.html").write_text(
        smm_detail_html(
            "SMM氧化铝现货指数全线上涨",
            "12月23日SMM山西氧化铝指数报2659.75元/吨。",
        ),
        encoding="utf-8",
    )
    (paths["web"] / "10jqka_late.html").write_text(
        web_html(
            title="12月24日氧化铝现货指数",
            body="12月24日SMM山西氧化铝指数报2650.00元/吨。",
            publish_time="2026-12-24 18:10:00",
            canonical="https://news.10jqka.com.cn/20261224/c9.shtml",
        ),
        encoding="utf-8",
    )
    assert ao.main(["--root", str(tmp_path)]) == 0
    quotes_path = paths["out"] / "quotes.csv"
    refs_path = paths["out"] / "references.csv"
    audit_path = paths["out"] / "audit.json"
    assert quotes_path.exists()
    assert refs_path.exists()
    assert audit_path.exists()
    with quotes_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ao.QP_HEADERS
        quotes = list(reader)
    assert [row["trade_date"] for row in quotes] == ["2026-12-23", "2026-12-25"]
    assert quotes[0]["spot_price"] == "2659.75"
    assert quotes[0]["evidence"].endswith("cache/detail/N1.html")
    assert quotes[1]["spot_price"] == "2658"
    for row in quotes:
        assert row["evidence"].startswith(ao.OWN_PREFIX)
        assert (tmp_path / row["evidence"]).exists()
    with refs_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ao.REF_HEADERS
        refs = list(reader)
    assert any(
        row["reason"] == "published_after_1800" and row["trade_date"] == "2026-12-24"
        for row in refs
    )
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    assert audit["worker_suffix"] == "ao_smm"
    assert audit["symbol"] == "ao"
    assert audit["benchmark"] == ao.BENCH
    assert audit["quotes_rows"] == 2
    assert audit["references_rows"] == len(refs)
    assert audit["min_trade_date"] == "2026-12-23"
    assert audit["max_trade_date"] == "2026-12-25"
    assert audit["cache_pages"] == 1
    assert audit["detail_pages"] == 1
    assert audit["web_pages"] == 1
    assert audit["reference_reasons"]["published_after_1800"] == 1

    first_quotes = quotes_path.read_text(encoding="utf-8")
    first_refs = refs_path.read_text(encoding="utf-8")
    assert ao.main(["--out", str(paths["out"])]) == 0
    assert quotes_path.read_text(encoding="utf-8") == first_quotes
    assert refs_path.read_text(encoding="utf-8") == first_refs


def test_validate_rejects_bad_quotes_and_evidence(tmp_path: Path) -> None:
    evidence_path = (
        tmp_path
        / "data"
        / "raw"
        / "rolling"
        / "spot8"
        / "ao_smm"
        / "cache"
        / "detail"
        / "N1.html"
    )
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text("evidence", encoding="utf-8")
    valid = {
        "symbol": "ao",
        "trade_date": "2026-12-23",
        "spot_price": "2659.75",
        "unit": "CNY/t",
        "published_at": "2026-12-23 16:10:00",
        "source": "SMM_live_flash_search",
        "url": "https://news.smm.cn/live/detail/N1",
        "grade": ao.BENCH["grade"],
        "location": "山西",
        "tax": ao.BENCH["tax"],
        "evidence": "data/raw/rolling/spot8/ao_smm/cache/detail/N1.html",
    }
    ao.validate([valid], set(), root=tmp_path)

    with pytest.raises(ValueError, match="duplicate"):
        ao.validate([valid, dict(valid)], set(), root=tmp_path)
    with pytest.raises(ValueError, match="overlaps approved"):
        ao.validate([valid], {"2026-12-23"}, root=tmp_path)

    late = dict(valid, published_at="2026-12-23 18:00:01")
    with pytest.raises(ValueError, match="time lock"):
        ao.validate([late], set(), root=tmp_path)
    wrong_day = dict(valid, published_at="2026-12-24 16:10:00")
    with pytest.raises(ValueError, match="time lock"):
        ao.validate([wrong_day], set(), root=tmp_path)

    outside = dict(
        valid, evidence="data/raw/rolling/spot8/other/cache/detail/N1.html"
    )
    with pytest.raises(ValueError, match="evidence outside"):
        ao.validate([outside], set(), root=tmp_path)
    backslash = dict(
        valid,
        evidence="data\\raw\\rolling\\spot8\\ao_smm\\cache\\detail\\N1.html",
    )
    with pytest.raises(ValueError, match="evidence outside"):
        ao.validate([backslash], set(), root=tmp_path)
    missing = dict(
        valid, evidence="data/raw/rolling/spot8/ao_smm/cache/detail/MISSING.html"
    )
    with pytest.raises(ValueError, match="evidence missing"):
        ao.validate([missing], set(), root=tmp_path)

    for field, value in (
        ("location", "全国"),
        ("grade", "氧化铝现货（SMM氧化铝指数）"),
        ("tax", "含税"),
        ("unit", "元/吨"),
    ):
        bad = dict(valid, **{field: value})
        with pytest.raises(ValueError, match="wrong benchmark"):
            ao.validate([bad], set(), root=tmp_path)

    for price in ("999.99", "10000.01", "not-a-number"):
        bad_price = dict(valid, spot_price=price)
        with pytest.raises(ValueError, match="bad price"):
            ao.validate([bad_price], set(), root=tmp_path)
