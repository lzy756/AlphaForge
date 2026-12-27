"""Thorough offline tests for scripts/spot8_b_port.py (suffix b_port)."""

from __future__ import annotations

import csv
import json
import urllib.parse
from decimal import Decimal
from pathlib import Path

import pandas as pd

from scripts import spot8_b_port as bp

EVIDENCE = "data/raw/rolling/spot8/b_port/cache/pages/674039168.html"


def desktop_url(date: str = "20260115", aid: str = "674039168") -> str:
    return f"https://news.10jqka.com.cn/{date}/c{aid}.shtml"


def mobile_url(aid: str = "674039168") -> str:
    return f"https://m.10jqka.com.cn/m{aid}_futures/"


def b_html(
    article_ts: str = "2026-01-15 15:45:26",
    update: str = "01-15 15:45",
    price: str = "4220",
    title: str = "【现货】1月15日进口大豆港口价格汇总",
    unit_text: str = "单位：元/吨",
    header: list[str] | None = None,
    rows: list[list[str]] | None = None,
) -> str:
    header = header or ["品名", "港口", "港口分销价", "涨跌"]
    rows = rows or [
        ["进口大豆", "广东港", "4200", "0"],
        ["进口大豆", "日照港（600017）", price, "0"],
        ["进口大豆", "天津港", "4210", "0"],
    ]
    head_html = "".join(f"<th>{cell}</th>" for cell in header)
    rows_html = "".join(
        "<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>"
        for row in rows
    )
    return (
        f"<html><head><title>{title}</title></head><body>"
        f"<span>{article_ts}</span>"
        f"<p>1月15日，进口大豆港口价格如下（{unit_text}；最新更新时间：{update}）：</p>"
        f"<table><tr>{head_html}</tr>{rows_html}</table></body></html>"
    )


def write_seed(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_page(pages: Path, aid: str, html: str) -> Path:
    pages.mkdir(parents=True, exist_ok=True)
    target = pages / f"{aid}.html"
    target.write_text(html, encoding="utf-8")
    return target


def make_env(tmp_path: Path, trade_dates: list[str] | None = None):
    root = tmp_path
    out = root / "data" / "raw" / "rolling" / "spot8" / "b_port"
    pages = out / "cache" / "pages"
    pages.mkdir(parents=True, exist_ok=True)
    seed = root / "config" / "spot8_seeds" / "b_port.txt"
    accepted = (
        root / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
    )
    returns = root / "data" / "processed" / "rolling" / "real_returns.parquet"
    returns.parent.mkdir(parents=True, exist_ok=True)
    dates = trade_dates or ["2026-01-15", "2026-01-16", "2026-01-19"]
    pd.DataFrame({"trade_date": dates}).to_parquet(returns)
    return root, out, pages, seed, accepted, returns


def run_collect(
    root: Path,
    out: Path,
    pages: Path,
    seed: Path,
    accepted: Path,
    returns: Path,
    **kwargs,
) -> dict:
    return bp.collect(
        out_dir=out,
        pages_dir=pages,
        seed_path=seed,
        accepted_path=accepted,
        returns_path=returns,
        project_root=root,
        delay=0,
        **kwargs,
    )


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def test_parse_desktop_c_shtml_uses_rizhao_column() -> None:
    parsed = bp.parse_10jqka_bean(
        b_html(price="4,220"), desktop_url()
    )
    assert parsed["price_value"] == Decimal("4220")
    assert parsed["header"] == ["品名", "港口", "港口分销价", "涨跌"]
    assert "日照港" in parsed["port_cell"]
    assert parsed["article_ts"] == "2026-01-15 15:45:26"
    assert parsed["update_dt"].strftime("%Y-%m-%d %H:%M") == "2026-01-15 15:45"
    assert parsed["url_date"].isoformat() == "2026-01-15"
    assert parsed["unit_declared"] is True


def test_parse_mobile_futures_template_appends_seconds() -> None:
    html = b_html(article_ts="2026-01-15 15:45", update="01-15 16:05")
    parsed = bp.parse_10jqka_bean(html, mobile_url())
    assert parsed["article_dt"].strftime("%Y-%m-%d %H:%M:%S") == "2026-01-15 15:45:00"
    assert parsed["article_ts"] == "2026-01-15 15:45:00"
    assert parsed["update_dt"].strftime("%Y-%m-%d %H:%M:%S") == "2026-01-15 16:05:00"
    assert parsed["url_date"] is None
    quote, ref, _ = bp.evaluate_b(
        mobile_url(), html, EVIDENCE, {"2026-01-15"}, set()
    )
    assert ref is None and quote is not None
    assert quote["trade_date"] == "2026-01-15"
    assert quote["published_at"] == "2026-01-15 16:05:00"
    assert quote["spot_price"] == "4220"
    assert quote["symbol"] == "b"
    assert quote["unit"] == "CNY/t"
    assert quote["source"] == bp.B_SOURCE
    assert quote["location"] == "日照港"
    assert quote["grade"] == "进口大豆（日照港港口分销价）"
    assert quote["tax"] == "未注明"


def test_desktop_uses_later_of_article_and_update_time() -> None:
    url = desktop_url()
    html = b_html(article_ts="2026-01-15 10:00:00", update="01-15 16:30")
    quote, ref, _ = bp.evaluate_b(url, html, EVIDENCE, {"2026-01-15"}, set())
    assert ref is None and quote is not None
    assert quote["published_at"] == "2026-01-15 16:30:00"
    assert quote["evidence"] == EVIDENCE


def test_time_lock_rejections() -> None:
    url = desktop_url()
    quote, ref, _ = bp.evaluate_b(
        url, b_html(update="01-15 18:01"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "晚于18:00" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        url,
        b_html(article_ts="2026-01-15 19:00:00", update="01-15 17:00"),
        EVIDENCE, {"2026-01-15"}, set(),
    )
    assert quote is None and "晚于18:00" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        url,
        b_html(article_ts="2026-01-15 18:00:00", update="01-15 18:00"),
        EVIDENCE, {"2026-01-15"}, set(),
    )
    assert quote is not None and quote["published_at"] == "2026-01-15 18:00:00"


def test_date_mismatches_rejected() -> None:
    url = desktop_url()
    quote, ref, _ = bp.evaluate_b(
        url,
        b_html(article_ts="2026-01-16 10:00:00", update="01-15 10:00"),
        EVIDENCE, {"2026-01-15", "2026-01-16"}, set(),
    )
    assert quote is None
    assert "不一致" in ref["reason"]

    html_title = b_html(
        article_ts="2026-01-15 10:00:00",
        update="01-15 10:00",
        title="【现货】1月14日进口大豆港口价格汇总",
    )
    quote, ref, _ = bp.evaluate_b(
        url, html_title, EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "标题" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        url, b_html(update="01-16 10:00"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "不同日" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        mobile_url(), b_html(update="01-16 10:00"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "不同日" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        url, b_html(), EVIDENCE, {"2026-01-16"}, set()
    )
    assert quote is None and "非real_returns交易日" in ref["reason"]


def test_table_unit_range_evidence_and_accepted_rules() -> None:
    url = desktop_url()
    quote, ref, _ = bp.evaluate_b(
        url, b_html(unit_text="单位：元/公斤"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "元/吨" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        url, b_html(price="1999"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "2000" in ref["reason"]
    quote, ref, _ = bp.evaluate_b(
        url, b_html(price="7001"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "7000" in ref["reason"]
    quote, ref, _ = bp.evaluate_b(
        url, b_html(price="7000"), EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is not None

    wrong_table = b_html(
        header=["品名", "港口", "涨跌"],
        rows=[["进口大豆", "日照港", "0"]],
    )
    quote, ref, _ = bp.evaluate_b(
        url, wrong_table, EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "表头" in ref["reason"]

    other_port = b_html(
        rows=[["进口大豆", "青岛港", "4220", "0"]]
    )
    quote, ref, _ = bp.evaluate_b(
        url, other_port, EVIDENCE, {"2026-01-15"}, set()
    )
    assert quote is None and "日照港" in ref["reason"]

    for bad_evidence in (
        "data/raw/rolling/spot8/pulse/cache/b/674039168.html",
        "C:/data/raw/rolling/spot8/b_port/cache/pages/674039168.html",
        "data/raw/rolling/spot8/b_port/../pulse/x.html",
    ):
        quote, ref, _ = bp.evaluate_b(
            url, b_html(), bad_evidence, {"2026-01-15"}, set()
        )
        assert quote is None and "证据路径" in ref["reason"]

    quote, ref, _ = bp.evaluate_b(
        url, b_html(), EVIDENCE, {"2026-01-15"}, {("b", "2026-01-15")}
    )
    assert quote is None and "accepted_rows" in ref["reason"]


def test_collect_desktop_and_mobile_writes_outputs(tmp_path: Path) -> None:
    root, out, pages, seed, accepted, returns = make_env(tmp_path)
    desktop_aid = "674039168"
    mobile_aid = "674039169"
    write_page(pages, desktop_aid, b_html(price="4220"))
    write_page(
        pages, mobile_aid,
        b_html(article_ts="2026-01-16 10:15", update="01-16 10:15", price="4230",
               title="【现货】1月16日进口大豆港口价格汇总"),
    )
    write_seed(seed, [desktop_url(aid=desktop_aid), mobile_url(aid=mobile_aid)])
    audit = run_collect(root, out, pages, seed, accepted, returns)
    assert audit["quotes_rows"] == 2
    quotes = read_csv(out / "quotes.csv")
    assert len(quotes) == 2
    with (out / "quotes.csv").open(encoding="utf-8", newline="") as fh:
        assert csv.DictReader(fh).fieldnames == bp.QUOTE_FIELDS
    with (out / "references.csv").open(encoding="utf-8", newline="") as fh:
        assert csv.DictReader(fh).fieldnames == bp.REFERENCE_FIELDS
    assert [row["trade_date"] for row in quotes] == ["2026-01-15", "2026-01-16"]
    assert [row["published_at"] for row in quotes] == [
        "2026-01-15 15:45:26", "2026-01-16 10:15:00",
    ]
    for row in quotes:
        assert row["symbol"] == "b"
        assert row["unit"] == "CNY/t"
        assert row["source"] == "同花顺iNews_进口大豆港口价格汇总"
        assert row["grade"] == "进口大豆（日照港港口分销价）"
        assert row["location"] == "日照港"
        assert row["tax"] == "未注明"
        assert row["evidence"].startswith("data/raw/rolling/spot8/b_port/")
        assert "\\" not in row["evidence"]
        assert not Path(row["evidence"]).is_absolute()
        assert (root / row["evidence"]).exists()
    audit_json = json.loads((out / "audit.json").read_text(encoding="utf-8"))
    assert audit_json["quotes_rows"] == 2
    assert audit_json["seed_urls"] == 2
    assert audit_json["missing_cache"] == []


def test_conflicting_same_day_prices_all_go_to_references(tmp_path: Path) -> None:
    root, out, pages, seed, accepted, returns = make_env(tmp_path)
    aid1, aid2 = "674039168", "674039169"
    write_page(pages, aid1, b_html(price="4220"))
    write_page(pages, aid2, b_html(price="4235"))
    write_seed(seed, [desktop_url(aid=aid1), desktop_url(aid=aid2)])
    audit = run_collect(root, out, pages, seed, accepted, returns)
    assert audit["quotes_rows"] == 0
    assert read_csv(out / "quotes.csv") == []
    refs = read_csv(out / "references.csv")
    assert len(refs) == 2
    assert {row["spot_price"] for row in refs} == {"4220", "4235"}
    assert all("冲突" in row["reason"] for row in refs)
    assert all(row["trade_date"] == "2026-01-15" for row in refs)


def test_accepted_external_skipped_but_own_evidence_kept(tmp_path: Path) -> None:
    root, out, pages, seed, accepted, returns = make_env(tmp_path)
    aid1, aid2 = "674039168", "674039169"
    write_page(pages, aid1, b_html(price="4220"))
    write_page(
        pages, aid2,
        b_html(article_ts="2026-01-16 10:15", update="01-16 10:15", price="4230",
               title="【现货】1月16日进口大豆港口价格汇总"),
    )
    write_seed(seed, [desktop_url(aid=aid1), desktop_url("20260116", aid2)])
    accepted.parent.mkdir(parents=True, exist_ok=True)
    accepted.write_text(
        "symbol,trade_date,url,evidence\n"
        "b,2026-01-15,https://external,"
        "data/raw/rolling/spot8/pulse/cache/b/674039168.html\n"
        "b,2026-01-16,https://own,"
        "data/raw/rolling/spot8/b_port/cache/pages/674039169.html\n",
        encoding="utf-8",
    )
    audit = run_collect(root, out, pages, seed, accepted, returns)
    quotes = read_csv(out / "quotes.csv")
    refs = read_csv(out / "references.csv")
    assert audit["quotes_rows"] == 1
    assert [row["trade_date"] for row in quotes] == ["2026-01-16"]
    assert any("accepted_rows" in row["reason"] for row in refs)


def test_collect_is_idempotent_and_keeps_own_accepted_rows(tmp_path: Path) -> None:
    root, out, pages, seed, accepted, returns = make_env(tmp_path)
    aid = "674039168"
    write_page(pages, aid, b_html(price="4220"))
    write_seed(seed, [desktop_url(aid=aid)])

    first = run_collect(root, out, pages, seed, accepted, returns)
    first_quotes = read_csv(out / "quotes.csv")
    first_refs = read_csv(out / "references.csv")
    second = run_collect(root, out, pages, seed, accepted, returns)
    second_quotes = read_csv(out / "quotes.csv")
    second_refs = read_csv(out / "references.csv")
    assert first["quotes_rows"] == second["quotes_rows"] == 1
    assert first_quotes == second_quotes
    assert first_refs == second_refs
    assert len({row["trade_date"] for row in second_quotes}) == 1

    accepted.parent.mkdir(parents=True, exist_ok=True)
    accepted.write_text(
        "symbol,trade_date,url,evidence\n"
        "b,2026-01-15,https://news.10jqka.com.cn/20260115/c674039168.shtml,"
        "data/raw/rolling/spot8/b_port/cache/pages/674039168.html\n",
        encoding="utf-8",
    )
    third = run_collect(root, out, pages, seed, accepted, returns)
    assert third["quotes_rows"] == 1
    assert read_csv(out / "quotes.csv") == first_quotes


def test_discover_filters_dedupes_prefers_desktop_and_preserves_seed(
    tmp_path: Path,
) -> None:
    class FakeResponse:
        def __init__(self, status: int, text: str) -> None:
            self.status_code = status
            self.text = text
            self.content = text.encode("utf-8")

    class FakeSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            return FakeResponse(
                200,
                "<html><body>"
                '<a data-mdurl="https://m.10jqka.com.cn/m111_futures/">a</a>'
                '<a data-mdurl="https://news.10jqka.com.cn/20260115/c111.shtml">b</a>'
                '<a data-mdurl="https://m.10jqka.com.cn/m222_futures/">c</a>'
                '<a data-mdurl="https://news.10jqka.com.cn/20260116/c333.shtml">d</a>'
                '<a data-mdurl="https://example.com/20260115/c444.shtml">e</a>'
                '<a data-mdurl="https://news.10jqka.com.cn/20260115/c111.shtml">f</a>'
                "</body></html>",
            )

    seed = tmp_path / "config" / "spot8_seeds" / "b_port.txt"
    write_seed(
        seed,
        [
            "# keep this comment",
            "https://news.10jqka.com.cn/20260110/c999.shtml",
            "https://m.10jqka.com.cn/m888_futures/",
        ],
    )
    session = FakeSession()
    stats = bp.discover_urls(
        start_year=2026, end_year=2026, delay=0, seed_path=seed, session=session
    )
    assert session.trust_env is False
    assert len(session.calls) == 24
    first_qs = urllib.parse.parse_qs(urllib.parse.urlparse(session.calls[0]).query)
    second_qs = urllib.parse.parse_qs(urllib.parse.urlparse(session.calls[1]).query)
    assert first_qs["pn"] == ["1"] and second_qs["pn"] == ["2"]
    query = first_qs["q"][0]
    assert "进口大豆港口价格汇总" in query
    assert "日照港" in query
    assert "site:10jqka.com.cn" in query
    assert "2026" in query and "1月" in query
    assert all(url.startswith("https://www.so.com/s?") for url in session.calls)
    assert stats["stopped"] is False
    assert stats["discovered"] == 3
    assert stats["discovered_urls"] == [
        desktop_url("20260115", "111"),
        mobile_url("222"),
        desktop_url("20260116", "333"),
    ]
    assert stats["appended"] == 3
    lines = seed.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "# keep this comment"
    assert lines[1] == "https://news.10jqka.com.cn/20260110/c999.shtml"
    assert lines[2] == "https://m.10jqka.com.cn/m888_futures/"
    assert lines[3:] == [
        desktop_url("20260115", "111"),
        mobile_url("222"),
        desktop_url("20260116", "333"),
    ]
    assert not any("m111_futures" in line for line in lines)


def test_discover_stops_immediately_on_block_status_and_challenge(tmp_path: Path) -> None:
    class FakeResponse:
        def __init__(self, status: int, text: str = "") -> None:
            self.status_code = status
            self.text = text
            self.content = text.encode("utf-8")

    class StatusSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            if len(self.calls) == 1:
                return FakeResponse(
                    200,
                    '<a data-mdurl="https://news.10jqka.com.cn/20260115/c500.shtml">x</a>',
                )
            return FakeResponse(403, "blocked")

    seed = tmp_path / "seeds.txt"
    session = StatusSession()
    stats = bp.discover_urls(
        start_year=2026, end_year=2026, delay=0, seed_path=seed, session=session
    )
    assert len(session.calls) == 2
    assert stats["stopped"] is True
    assert "403" in stats["stop_reason"]
    assert desktop_url("20260115", "500") in seed.read_text(encoding="utf-8")

    class ChallengeSession:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            return FakeResponse(200, "<html>安全验证 captcha antispider</html>")

    challenge = ChallengeSession()
    seed2 = tmp_path / "seeds2.txt"
    stats2 = bp.discover_urls(
        start_year=2026, end_year=2026, delay=0, seed_path=seed2, session=challenge
    )
    assert len(challenge.calls) == 1
    assert stats2["stopped"] is True
    assert not seed2.exists()


def test_fetch_missing_utf8_gb18030_and_stops_on_block(tmp_path: Path) -> None:
    class FakeResponse:
        def __init__(self, status: int, content: bytes) -> None:
            self.status_code = status
            self.content = content

    class FetchSession:
        def __init__(self, responses: dict[str, FakeResponse]) -> None:
            self.responses = responses
            self.calls: list[str] = []
            self.trust_env = True

        def get(self, url: str, timeout: float = 0, **kwargs):
            self.calls.append(url)
            return self.responses[url]

    pages = tmp_path / "cache" / "pages"
    url_utf8 = desktop_url("20260115", "111")
    url_gb = mobile_url("222")
    session = FetchSession({
        url_utf8: FakeResponse(200, "<html><body>中文 元/吨</body></html>".encode("utf-8")),
        url_gb: FakeResponse(200, "<html><body>大豆 元/吨</body></html>".encode("gb18030")),
    })
    fetched, errors = bp.fetch_missing(
        [url_utf8, url_gb], pages_dir=pages, delay=0, session=session
    )
    assert fetched == 2 and errors == []
    assert session.trust_env is False
    assert "中文" in (pages / "111.html").read_text(encoding="utf-8")
    assert "大豆" in (pages / "222.html").read_text(encoding="utf-8")

    url_existing = desktop_url("20260116", "333")
    url_blocked = desktop_url("20260119", "444")
    (pages / "333.html").write_text("already cached", encoding="utf-8")
    blocked_session = FetchSession({
        url_existing: FakeResponse(200, b"should not fetch"),
        url_blocked: FakeResponse(200, "請完成安全验证 验证码".encode("gb18030")),
    })
    fetched2, errors2 = bp.fetch_missing(
        [url_existing, url_blocked], pages_dir=pages, delay=0, session=blocked_session
    )
    assert fetched2 == 0
    assert len(blocked_session.calls) == 1
    assert blocked_session.calls == [url_blocked]
    assert any("blocked" in error for error in errors2)
    assert not (pages / "444.html").exists()

    url_403 = desktop_url("20260119", "555")
    url_after = desktop_url("20260119", "666")
    blocked_status = FetchSession({
        url_403: FakeResponse(403, b"forbidden"),
        url_after: FakeResponse(200, b"should not fetch"),
    })
    fetched3, errors3 = bp.fetch_missing(
        [url_403, url_after], pages_dir=pages, delay=0, session=blocked_status
    )
    assert fetched3 == 0
    assert blocked_status.calls == [url_403]
    assert any("403" in error for error in errors3)


def test_seed_merge_preserves_lines_and_upgrades_mobile_to_desktop(
    tmp_path: Path,
) -> None:
    seed = tmp_path / "seeds.txt"
    seed.write_text(
        "https://m.10jqka.com.cn/m111_futures/\n"
        "https://news.10jqka.com.cn/20260115/c222.shtml",
        encoding="utf-8",
    )
    appended = bp.merge_seed_urls(
        seed,
        [
            desktop_url("20260115", "111"),
            desktop_url("20260115", "222"),
            mobile_url("111"),
            mobile_url("333"),
        ],
    )
    assert appended == [desktop_url("20260115", "111"), mobile_url("333")]
    lines = seed.read_text(encoding="utf-8").splitlines()
    assert lines == [
        "https://m.10jqka.com.cn/m111_futures/",
        "https://news.10jqka.com.cn/20260115/c222.shtml",
        desktop_url("20260115", "111"),
        mobile_url("333"),
    ]
