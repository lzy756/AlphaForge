"""Offline tests for scripts/spot8_nr_hist.py (Worker E suffix nr_hist)."""

from __future__ import annotations

import csv
import json
import sys
import urllib.parse
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import scripts.spot8_nr_hist as nr  # noqa: E402


def nr_html(
    month: int,
    day: int,
    publish: str,
    price: int,
    *,
    title_prefix: str = "[天然橡胶]：",
    title_suffix: str = "（下午）山东青岛市场20号胶天然橡胶价格行情",
    usd: str | None = None,
) -> str:
    usd_text = usd if usd is not None else str(price)
    title = f"{title_prefix}{month}月{day}日{title_suffix}"
    return f"""<!DOCTYPE html>
<html>
<head>
  <title>{title}-我的钢铁网</title>
  <meta name="detailTit" content="{title}" />
  <meta name="publish" content="published at {publish} from unknown" />
</head>
<body>
  <h2 class="page-article-title">{title}</h2>
  <div class="page-article-info">
    <span class='source'>{publish[:16]}</span>
    <span class='time'>来源：隆众资讯</span>
  </div>
  <div id="text">
    <table>
      <tr>
        <th>市场类型</th><th>胶种类型</th><th>价格类型</th>
        <th>{month} 月{day}日</th><th>{month} 月{day - 1}日</th>
        <th>涨跌</th><th>单位</th>
        <th>人民币参考价</th><th>单位</th>
      </tr>
      <tr>
        <td>青岛市场</td><td>STR20 （泰国20号胶）</td><td>库内现货</td>
        <td>{usd_text}</td><td>{usd_text}</td><td>0</td><td>美元/吨</td>
        <td>{price}</td><td>元/吨</td>
      </tr>
    </table>
    <p>注：人民币参考价=美元兑人民币汇率（1.0）×美元价格，价格取整，仅供参考。</p>
  </div>
</body>
</html>
"""


def login_gated_html(month: int, day: int, publish: str) -> str:
    title = (
        f"[天然橡胶]：{month}月{day}日（下午）"
        "山东青岛市场20号胶天然橡胶价格行情"
    )
    return f"""<!DOCTYPE html>
<html>
<head>
  <title>{title}-我的钢铁网</title>
  <meta name="publish" content="published at {publish} from unknown" />
</head>
<body>
  <h2 class="page-article-title">{title}</h2>
  <div class="page-article-info">
    <span class='source'>{publish[:16]}</span>
    <span class='time'>来源：隆众资讯</span>
  </div>
  <div class="article-content-login">
    20号胶市场报盘价格统计，登录后查看完整表格。
  </div>
</body>
</html>
"""


def morning_schema_html(month: int, day: int, publish: str, price: int) -> str:
    title = (
        f"[天然橡胶]：{month}月{day}日（上午）"
        "山东青岛市场20号胶天然橡胶价格行情"
    )
    return f"""<!DOCTYPE html>
<html>
<head>
  <title>{title}-我的钢铁网</title>
  <meta name="publish" content="published at {publish} from unknown" />
</head>
<body>
  <h2 class="page-article-title">{title}</h2>
  <div class="page-article-info">
    <span class='source'>{publish[:16]}</span>
    <span class='time'>来源：隆众资讯</span>
  </div>
  <div id="text">
    <p>上午报盘：是否交割品 近港 现货 {price} 元/吨</p>
  </div>
</body>
</html>
"""


class FakeResponse:
    def __init__(self, status: int, body: str | bytes) -> None:
        self.status_code = status
        if isinstance(body, bytes):
            self.content = body
            try:
                self.text = body.decode("utf-8")
            except UnicodeDecodeError:
                self.text = body.decode("gb18030", errors="replace")
        else:
            self.text = body
            self.content = body.encode("utf-8")


class FakeSession:
    def __init__(self, responses) -> None:
        self.responses = responses
        self.calls: list[str] = []
        self.trust_env = True

    def get(self, url: str, timeout: float = 0, **kwargs):
        self.calls.append(url)
        if callable(self.responses):
            return self.responses(url, len(self.calls))
        if isinstance(self.responses, dict):
            item = self.responses[url]
        else:
            item = self.responses[min(len(self.calls) - 1, len(self.responses) - 1)]
        if isinstance(item, Exception):
            raise item
        return item


def write_seed(path: Path, lines: list[str], trailing_newline: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "\n".join(lines)
    if trailing_newline and lines:
        text += "\n"
    path.write_text(text, encoding="utf-8")


def write_page(pages_dir: Path, url: str, html: str, encoding: str = "utf-8") -> Path:
    pages_dir.mkdir(parents=True, exist_ok=True)
    target = pages_dir / f"{nr.article_key(url)}.html"
    target.write_text(html, encoding=encoding)
    return target


def make_env(tmp_path: Path, trade_dates: list[str] | None = None, seed_lines=None):
    root = tmp_path
    out = root / "data" / "raw" / "rolling" / "spot8" / "nr_hist"
    pages_dir = out / "cache" / "pages"
    list_dir = out / "cache" / "list"
    evidence_dir = out / "evidence"
    config_dir = root / "config" / "spot8_seeds"
    seed = config_dir / "nr_hist.txt"
    accepted = (
        root / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
    )
    returns = root / "data" / "processed" / "rolling" / "real_returns.parquet"
    for directory in (
        pages_dir,
        list_dir,
        evidence_dir,
        config_dir,
        accepted.parent,
        returns.parent,
    ):
        directory.mkdir(parents=True, exist_ok=True)
    dates = trade_dates or [
        "2026-02-12",
        "2026-02-13",
        "2026-02-19",
        "2026-02-20",
        "2026-02-24",
        "2026-02-25",
        "2026-02-26",
        "2026-02-27",
    ]
    pd.DataFrame(
        {"symbol": ["nr"] * len(dates), "trade_date": dates}
    ).to_parquet(returns)
    if seed_lines is not None:
        write_seed(seed, seed_lines)
    return {
        "root": root,
        "out": out,
        "pages_dir": pages_dir,
        "list_dir": list_dir,
        "evidence_dir": evidence_dir,
        "config_dir": config_dir,
        "seed": seed,
        "accepted": accepted,
        "returns": returns,
    }


def run_collect(env: dict, **kwargs) -> dict:
    params = dict(
        offline=True,
        project_root=env["root"],
        out_dir=env["out"],
        pages_dir=env["pages_dir"],
        list_dir=env["list_dir"],
        evidence_dir=env["evidence_dir"],
        seed_path=env["seed"],
        accepted_path=env["accepted"],
        returns_path=env["returns"],
        quotes_path=env["out"] / "quotes.csv",
        references_path=env["out"] / "references.csv",
        audit_path=env["out"] / "audit.json",
        delay=0,
    )
    params.update(kwargs)
    return nr.collect(**params)


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def read_header(path: Path) -> list[str]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh).fieldnames or [])


def post_url(month: int, day: int, code: str, host: str = "nenghua.mysteel.com") -> str:
    year_month = f"26{month:02d}{day:02d}16"
    return f"https://{host}/a/{year_month}/{code}.html"


def test_load_seeds_dedupes_comments_and_missing_file(tmp_path: Path) -> None:
    seed = tmp_path / "seeds.txt"
    seed.write_text(
        "# comment\nhttps://x/1\n\nhttps://x/2\nhttps://x/1\n",
        encoding="utf-8",
    )
    assert nr.load_seeds(seed) == ["https://x/1", "https://x/2"]
    assert nr.load_seeds(tmp_path / "missing.txt") == []


def test_article_key_is_deterministic_and_collision_free(tmp_path: Path) -> None:
    u1 = post_url(1, 8, "63E08FAF7DC5CC46")
    u2 = post_url(1, 9, "63E08FAF7DC5CC46")
    assert nr.article_key(u1) == nr.article_key(u1)
    assert nr.article_key(u1) != nr.article_key(u2)
    assert nr.cache_path(u1, tmp_path).name != nr.cache_path(u2, tmp_path).name
    assert nr.cache_path_for(u1, tmp_path) == nr.cache_path(u1, tmp_path)
    assert u1.count("26010816") == 1
    assert nr.cache_path(u1, tmp_path).parent == tmp_path


def test_is_valid_evidence_requires_own_prefix_posix_relative() -> None:
    valid = (
        "data/raw/rolling/spot8/nr_hist/cache/pages/26010816_ABC_12345678.html"
    )
    assert nr.is_valid_evidence(valid) is True
    assert nr.is_valid_evidence("") is False
    assert nr.is_valid_evidence(valid.replace("/", "\\")) is False
    assert nr.is_valid_evidence("C:/data/raw/rolling/spot8/nr_hist/x.html") is False
    assert nr.is_valid_evidence("/data/raw/rolling/spot8/nr_hist/x.html") is False
    assert nr.is_valid_evidence("data/raw/rolling/spot8/rubber/cache/x.html") is False
    assert (
        nr.is_valid_evidence("data/raw/rolling/spot8/nr_hist/../rubber/x.html")
        is False
    )


def test_offline_collect_writes_outputs_schema_evidence_and_benchmark(
    tmp_path: Path,
) -> None:
    env = make_env(tmp_path)
    u1 = post_url(2, 25, "AAAAAAAAAAAAAAAA")
    u2 = post_url(2, 26, "BBBBBBBBBBBBBBBB")
    write_page(
        env["pages_dir"], u1, nr_html(2, 25, "2026-02-25 16:27:00", 14349)
    )
    write_page(
        env["pages_dir"], u2, nr_html(2, 26, "2026-02-26 16:30:00", 14400)
    )
    write_seed(env["seed"], [u1, u2])

    audit = run_collect(env)

    assert audit["suffix"] == "nr_hist"
    assert audit["symbol"] == "nr"
    assert audit["benchmark"] == (
        "隆众资讯（我的钢铁网Mysteel转载） "
        "青岛市场 STR20（泰国20号胶）库内现货 人民币参考价 (CNY/t)"
    )
    assert audit["quotes_rows"] == 2
    assert audit["references_rows"] == 0
    assert audit["seed_urls"] == 2
    assert audit["missing_cache"] == []
    assert audit["first_date"] == "2026-02-25"
    assert audit["last_date"] == "2026-02-26"
    assert audit["evidence_files"] == 2
    assert (env["out"] / "cache" / "list").is_dir()
    assert (env["out"] / "cache" / "pages").is_dir()
    assert (env["out"] / "evidence").is_dir()

    quotes_path = env["out"] / "quotes.csv"
    references_path = env["out"] / "references.csv"
    assert read_header(quotes_path) == nr.QUOTE_COLUMNS
    assert read_header(references_path) == nr.REFERENCE_COLUMNS
    quotes = read_csv(quotes_path)
    assert [row["trade_date"] for row in quotes] == ["2026-02-25", "2026-02-26"]
    assert [row["spot_price"] for row in quotes] == ["14349", "14400"]
    for row in quotes:
        assert row["symbol"] == "nr"
        assert row["unit"] == "CNY/t"
        assert row["source"] == "隆众资讯（我的钢铁网Mysteel转载）"
        assert "STR20" in row["grade"] and "库内现货" in row["grade"]
        assert "青岛" in row["location"] and "保税" in row["location"]
        assert "未注明税费" in row["tax"]
        assert row["evidence"].startswith("data/raw/rolling/spot8/nr_hist/")
        assert "\\" not in row["evidence"]
        assert not Path(row["evidence"]).is_absolute()
        assert (env["root"] / row["evidence"]).exists()
    evidence_json = env["out"] / "evidence" / "nr_2026-02-25.json"
    assert evidence_json.exists()
    payload = json.loads(evidence_json.read_text(encoding="utf-8"))
    assert payload["benchmark"] == nr.BENCHMARK
    assert payload["spot_price"] == 14349
    assert payload["evidence_cache_file"].startswith(
        "data/raw/rolling/spot8/nr_hist/cache/pages/"
    )

    audit_json = json.loads((env["out"] / "audit.json").read_text(encoding="utf-8"))
    assert audit_json["quotes_rows"] == 2
    assert audit_json["offline"] is True


def test_references_route_parser_filters_prior_and_nontrading(tmp_path: Path) -> None:
    env = make_env(tmp_path)
    ok_url = post_url(2, 25, "OK00000000000001")
    login_url = post_url(2, 20, "LOGIN00000000001")
    morning_url = post_url(2, 19, "MORNING000000001")
    late_url = post_url(2, 27, "LATE000000000001")
    weekend_url = post_url(3, 1, "WEEKEND000000001")
    prior_url = post_url(2, 13, "PRIOR00000000001")
    own_url = post_url(2, 12, "OWN000000000001")
    missing_url = post_url(2, 24, "MISSING000000001")

    write_page(env["pages_dir"], ok_url, nr_html(2, 25, "2026-02-25 16:27:00", 14349))
    write_page(env["pages_dir"], login_url, login_gated_html(2, 20, "2026-02-20 16:30:00"))
    write_page(
        env["pages_dir"],
        morning_url,
        morning_schema_html(2, 19, "2026-02-19 09:30:00", 14200),
    )
    write_page(env["pages_dir"], late_url, nr_html(2, 27, "2026-02-27 18:30:00", 14500))
    write_page(
        env["pages_dir"], weekend_url, nr_html(3, 1, "2026-03-01 16:30:00", 14600)
    )
    write_page(env["pages_dir"], prior_url, nr_html(2, 13, "2026-02-13 16:20:00", 13741))
    own_path = write_page(
        env["pages_dir"], own_url, nr_html(2, 12, "2026-02-12 16:30:00", 13700)
    )
    write_seed(
        env["seed"],
        [
            ok_url,
            login_url,
            morning_url,
            late_url,
            weekend_url,
            prior_url,
            own_url,
            missing_url,
        ],
    )
    env["accepted"].write_text(
        "symbol,trade_date,evidence\n"
        "nr,2026-02-13,data/raw/rolling/spot8/coastal/cache/nr/x.html\n"
        "nr,2026-02-12,data/raw/rolling/spot8/nr_hist/cache/pages/"
        f"{own_path.name}\n"
        "b,2026-02-25,data/raw/rolling/spot8/metals/cache/b/x.html\n",
        encoding="utf-8",
    )

    audit = run_collect(env)
    quotes = read_csv(env["out"] / "quotes.csv")
    references = read_csv(env["out"] / "references.csv")

    assert [row["trade_date"] for row in quotes] == ["2026-02-12", "2026-02-25"]
    assert audit["prior_approved_nr_dates_excluded"] == 1
    status_by_date = {(row["trade_date"], row["status"]) for row in references}
    assert ("2026-02-20", "login_gated_truncated_preview") in status_by_date
    assert (
        "2026-02-19",
        "nonstandard_morning_or_intraday_schema",
    ) in status_by_date
    assert ("2026-02-27", "publish_after_1800") in status_by_date
    assert ("2026-03-01", "excluded_not_trading_day") in status_by_date
    assert ("2026-02-13", "excluded_prior_approved_date") in status_by_date
    assert ("", "fetch_failed") in status_by_date
    assert not any(row["trade_date"] == "2026-02-12" for row in references)
    assert not any(row["trade_date"] == "2026-02-24" and row["status"] != "fetch_failed"
                   for row in references)

    for row in quotes + references:
        evidence = row["evidence"]
        if not evidence:
            continue
        assert evidence.startswith("data/raw/rolling/spot8/nr_hist/")
        assert "\\" not in evidence
        assert not Path(evidence).is_absolute()
        assert (env["root"] / evidence).exists()


def test_dedupe_supersede_conflict_and_duplicate_same_day(tmp_path: Path) -> None:
    env = make_env(tmp_path)
    early_url = post_url(2, 25, "EARLY00000000001")
    latest_url = post_url(2, 25, "LATEST0000000001")
    conflict_a = post_url(2, 26, "CONFLICTA0000001")
    conflict_b = post_url(2, 26, "CONFLICTB0000001")
    desktop_url = post_url(2, 27, "DESKTOP000000001")
    mobile_url = post_url(
        2, 27, "DESKTOP000000001_abc", host="nenghua.m.mysteel.com"
    )
    write_page(env["pages_dir"], early_url, nr_html(2, 25, "2026-02-25 16:20:00", 14000))
    write_page(env["pages_dir"], latest_url, nr_html(2, 25, "2026-02-25 16:40:00", 14100))
    write_page(env["pages_dir"], conflict_a, nr_html(2, 26, "2026-02-26 16:30:00", 14200))
    write_page(env["pages_dir"], conflict_b, nr_html(2, 26, "2026-02-26 16:30:00", 14250))
    write_page(env["pages_dir"], desktop_url, nr_html(2, 27, "2026-02-27 16:30:00", 14300))
    write_page(env["pages_dir"], mobile_url, nr_html(2, 27, "2026-02-27 16:30:00", 14300))
    write_seed(
        env["seed"],
        [early_url, latest_url, conflict_a, conflict_b, desktop_url, mobile_url],
    )

    run_collect(env)
    quotes = read_csv(env["out"] / "quotes.csv")
    references = read_csv(env["out"] / "references.csv")

    assert [row["trade_date"] for row in quotes] == ["2026-02-25", "2026-02-27"]
    assert [row["spot_price"] for row in quotes] == ["14100", "14300"]
    assert quotes[1]["url"] == desktop_url

    statuses = {(row["trade_date"], row["status"]) for row in references}
    assert ("2026-02-25", "superseded_earlier_publication_reference_only") in statuses
    assert ("2026-02-26", "conflicting_same_date_reference_only") in statuses
    assert ("2026-02-27", "duplicate_same_date_reference_only") in statuses
    conflict_rows = [
        row for row in references
        if row["status"] == "conflicting_same_date_reference_only"
    ]
    assert {
        float(row["reference_price"]) for row in conflict_rows
    } == {14200.0, 14250.0}


def test_invalid_evidence_path_is_rejected(tmp_path: Path) -> None:
    html = nr_html(2, 25, "2026-02-25 16:27:00", 14349)
    page = {
        "seed_index": 0,
        "url": post_url(2, 25, "BADPATH000000001"),
        "cache_rel": "data/raw/rolling/spot8/rubber/cache/rubber_000.html",
        "html": html,
        "fetch_error": "",
    }
    accepted, references, entries, selection = nr.evaluate_pages(
        [page], set(), {"2026-02-25"}
    )
    assert accepted == []
    assert entries == []
    assert selection == []
    assert len(references) == 1
    assert references[0]["status"] == "invalid_evidence_path"
    assert references[0]["evidence"] == ""
    assert "nr_hist" in references[0]["reason"]


def test_fetch_collect_decodes_utf8_gb18030_and_skips_cached(tmp_path: Path) -> None:
    env = make_env(tmp_path, trade_dates=["2026-02-24", "2026-02-25", "2026-02-26"])
    cached_url = post_url(2, 24, "CACHED0000000001")
    utf8_url = post_url(2, 25, "UTF8000000000001")
    gb_url = post_url(2, 26, "GB18030000000001")
    write_page(env["pages_dir"], cached_url, nr_html(2, 24, "2026-02-24 16:30:00", 14000))
    write_seed(env["seed"], [cached_url, utf8_url, gb_url])
    session = FakeSession(
        {
            utf8_url: FakeResponse(
                200, nr_html(2, 25, "2026-02-25 16:30:00", 14100).encode("utf-8")
            ),
            gb_url: FakeResponse(
                200, nr_html(2, 26, "2026-02-26 16:30:00", 14200).encode("gb18030")
            ),
        }
    )

    audit = run_collect(env, fetch=True, session=session)

    assert session.trust_env is False
    assert session.calls == [utf8_url, gb_url]
    assert audit["fetch"]["fetched"] == 2
    assert audit["fetch"]["errors"] == []
    assert "20号胶" in (env["pages_dir"] / f"{nr.article_key(gb_url)}.html").read_text(
        encoding="utf-8"
    )
    quotes = read_csv(env["out"] / "quotes.csv")
    assert [row["trade_date"] for row in quotes] == [
        "2026-02-24",
        "2026-02-25",
        "2026-02-26",
    ]
    assert [row["spot_price"] for row in quotes] == ["14000", "14100", "14200"]


def test_fetch_missing_stops_immediately_on_403_and_captcha(tmp_path: Path) -> None:
    pages = tmp_path / "pages"
    u1 = post_url(2, 24, "FIRST00000000001")
    u2 = post_url(2, 25, "SECOND0000000001")
    u3 = post_url(2, 26, "THIRD00000000001")
    session = FakeSession(
        [
            FakeResponse(200, nr_html(2, 24, "2026-02-24 16:30:00", 14000)),
            FakeResponse(403, b"forbidden"),
            FakeResponse(200, nr_html(2, 26, "2026-02-26 16:30:00", 14200)),
        ]
    )
    fetched, errors = nr.fetch_missing([u1, u2, u3], pages_dir=pages, delay=0, session=session)
    assert fetched == 1
    assert session.calls == [u1, u2]
    assert any("403" in error for error in errors)
    assert (pages / f"{nr.article_key(u1)}.html").exists()
    assert not (pages / f"{nr.article_key(u2)}.html").exists()
    assert not (pages / f"{nr.article_key(u3)}.html").exists()

    pages2 = tmp_path / "pages2"
    blocked_url = post_url(2, 27, "CAPTCHA000000001")
    after_url = post_url(2, 27, "AFTER00000000001")
    captcha_session = FakeSession(
        [
            FakeResponse(200, "请完成安全验证 验证码 中文".encode("gb18030")),
            FakeResponse(200, nr_html(2, 27, "2026-02-27 16:30:00", 14300)),
        ]
    )
    fetched2, errors2 = nr.fetch_missing(
        [blocked_url, after_url], pages_dir=pages2, delay=0, session=captcha_session
    )
    assert fetched2 == 0
    assert captcha_session.calls == [blocked_url]
    assert any("blocked" in error for error in errors2)
    assert not (pages2 / f"{nr.article_key(blocked_url)}.html").exists()
    assert not (pages2 / f"{nr.article_key(after_url)}.html").exists()


def test_cache_names_do_not_depend_on_seed_order(tmp_path: Path) -> None:
    env = make_env(tmp_path)
    u1 = post_url(2, 25, "ORDER00000000001")
    u2 = post_url(2, 26, "ORDER00000000002")
    write_page(env["pages_dir"], u1, nr_html(2, 25, "2026-02-25 16:27:00", 14349))
    write_page(env["pages_dir"], u2, nr_html(2, 26, "2026-02-26 16:30:00", 14400))
    write_seed(env["seed"], [u1, u2])
    run_collect(env)
    quotes1 = read_csv(env["out"] / "quotes.csv")
    refs1 = read_csv(env["out"] / "references.csv")
    write_seed(env["seed"], [u2, u1])
    run_collect(env)
    quotes2 = read_csv(env["out"] / "quotes.csv")
    refs2 = read_csv(env["out"] / "references.csv")
    assert quotes1 == quotes2
    assert refs1 == refs2
    assert {row["evidence"] for row in quotes1} == {
        "data/raw/rolling/spot8/nr_hist/cache/pages/"
        f"{nr.article_key(u1)}.html",
        "data/raw/rolling/spot8/nr_hist/cache/pages/"
        f"{nr.article_key(u2)}.html",
    }


def test_scan_list_filters_caches_and_merges_seed(tmp_path: Path) -> None:
    env = make_env(tmp_path)
    existing = post_url(1, 1, "EXISTING00000001")
    write_seed(env["seed"], ["# keep this comment", existing], trailing_newline=False)
    page1 = (
        "<html><body>"
        f'<a href="{post_url(1, 8, "AAA1111111111111")}" '
        'title="[天然橡胶]：1月8日（下午）山东青岛市场20号胶天然橡胶价格行情">a</a>'
        '<a href="//nenghua.mysteel.com/a/26010916/BBB2222222222222.html">'
        "山东青岛市场 STR20 价格行情</a>"
        '<a href="/a/26011016/CCC3333333333333.html" '
        'title="山东青岛市场天然橡胶价格行情">c</a>'
        f'<a href="{post_url(1, 11, "DDD4444444444444")}" '
        'title="上海市场20号胶价格行情">d</a>'
        f'<a href="{post_url(1, 12, "EEE5555555555555")}" '
        'title="山东青岛市场混合胶价格行情">e</a>'
        '<a href="https://example.com/a/26011316/FFF666.html" '
        'title="山东青岛市场20号胶价格行情">f</a>'
        f'<a href="{post_url(1, 8, "AAA1111111111111")}" '
        'title="山东青岛市场20号胶价格行情">dup</a>'
        "</body></html>"
    )
    page2 = "<html><body>no articles here</body></html>"
    session = FakeSession(
        [FakeResponse(200, page1), FakeResponse(200, page2)]
    )
    stats = nr.scan_list_urls(
        max_pages=5,
        delay=0,
        session=session,
        list_dir=env["list_dir"],
        seed_path=env["seed"],
        out_dir=env["out"],
        project_root=env["root"],
    )
    assert session.trust_env is False
    assert session.calls == [
        nr.LIST_URL_TEMPLATE.format(page=1),
        nr.LIST_URL_TEMPLATE.format(page=2),
    ]
    assert stats["pages"] == 2
    assert stats["stopped"] is True
    assert stats["stop_reason"] == "empty"
    assert stats["list_cache_files"] == [
        "data/raw/rolling/spot8/nr_hist/cache/list/p01.html",
        "data/raw/rolling/spot8/nr_hist/cache/list/p02.html",
    ]
    assert (env["list_dir"] / "p01.html").exists()
    assert (env["list_dir"] / "p02.html").exists()
    expected = [
        "https://nenghua.mysteel.com/a/26010816/AAA1111111111111.html",
        "https://nenghua.mysteel.com/a/26010916/BBB2222222222222.html",
        "https://nenghua.mysteel.com/a/26011016/CCC3333333333333.html",
    ]
    assert stats["discovered_urls"] == expected
    assert stats["appended_urls"] == expected
    lines = env["seed"].read_text(encoding="utf-8").splitlines()
    assert lines == ["# keep this comment", existing, *expected]


@pytest.mark.parametrize("block_status", [403, 429])
def test_scan_list_stops_on_block_status_and_captcha(
    tmp_path: Path, block_status: int
) -> None:
    env = make_env(tmp_path)
    write_seed(env["seed"], ["https://nenghua.mysteel.com/a/26010116/OLD000.html"])
    before = env["seed"].read_text(encoding="utf-8")
    session = FakeSession([FakeResponse(block_status, "blocked")])
    stats = nr.scan_list_urls(
        max_pages=10,
        delay=0,
        session=session,
        list_dir=env["list_dir"],
        seed_path=env["seed"],
        out_dir=env["out"],
        project_root=env["root"],
    )
    assert len(session.calls) == 1
    assert stats["stopped"] is True
    assert str(block_status) in stats["stop_reason"]
    assert env["seed"].read_text(encoding="utf-8") == before
    assert not (env["list_dir"] / "p01.html").exists()

    captcha_session = FakeSession(
        [FakeResponse(200, "<html>captcha 安全验证 验证码 antispider</html>")]
    )
    stats2 = nr.scan_list_urls(
        max_pages=10,
        delay=0,
        session=captcha_session,
        list_dir=env["list_dir"],
        seed_path=env["seed"],
        out_dir=env["out"],
        project_root=env["root"],
    )
    assert len(captcha_session.calls) == 1
    assert stats2["stopped"] is True
    assert "challenge" in stats2["stop_reason"]
    assert env["seed"].read_text(encoding="utf-8") == before
    assert not (env["list_dir"] / "p02.html").exists()


def test_discover_queries_years_extracts_and_merges_seed(tmp_path: Path) -> None:
    env = make_env(tmp_path)
    existing = "https://nenghua.mysteel.com/a/25010116/EXIST0000000001.html"
    write_seed(env["seed"], ["# keep comment", existing])
    result_html = (
        "<html><body>"
        '<a data-mdurl="https://nenghua.mysteel.com/a/24010516/ABCDEF1234567890.html">a</a>'
        '<a data-mdurl="http://nenghua.mysteel.com/a/24010616/BBBBBBBBBBBBBBBB.html?x=1">b</a>'
        '<a data-mdurl="https://nenghua.m.mysteel.com/a/24010716/'
        'CCCCCCCCCCCCCCCC_abc.html">mobile-ignored</a>'
        '<a data-mdurl="https://example.com/a/24010816/DDDDDDDDDDDDDDDD.html">x</a>'
        '<a data-mdurl="/a/24010916/EEEEEEEEEEEEEEEE.html">relative</a>'
        '<a data-mdurl="https://nenghua.mysteel.com/a/24010516/'
        'ABCDEF1234567890.html">dup</a>'
        "</body></html>"
    )
    session = FakeSession([FakeResponse(200, result_html)])

    stats = nr.discover_urls(
        start_year=2024,
        end_year=2026,
        delay=0,
        seed_path=env["seed"],
        session=session,
        out_dir=env["out"],
        project_root=env["root"],
    )
    assert session.trust_env is False
    assert len(session.calls) == 6
    queries = []
    for call in session.calls:
        parsed = urllib.parse.urlparse(call)
        params = urllib.parse.parse_qs(parsed.query)
        assert parsed.scheme == "https" and parsed.netloc == "www.so.com"
        assert params["pn"] == ["1"]
        query = params["q"][0]
        assert str(query).split()[-1] in {"2024", "2025", "2026"}
        queries.append(query)
    for year in ("2024", "2025", "2026"):
        year_queries = [q for q in queries if q.endswith(year)]
        assert len(year_queries) == 2
        assert any("山东青岛市场20号胶天然橡胶价格行情" in q for q in year_queries)
        assert any(
            "山东青岛市场20号胶 site:mysteel.com" in q for q in year_queries
        )
    expected = [
        "https://nenghua.mysteel.com/a/24010516/ABCDEF1234567890.html",
        "https://nenghua.mysteel.com/a/24010616/BBBBBBBBBBBBBBBB.html",
        "https://nenghua.mysteel.com/a/24010916/EEEEEEEEEEEEEEEE.html",
    ]
    assert stats["queries"] == 6
    assert stats["pages"] == 6
    assert stats["stopped"] is False
    assert stats["discovered_urls"] == expected
    assert stats["appended_urls"] == expected
    assert env["seed"].read_text(encoding="utf-8").splitlines() == [
        "# keep comment",
        existing,
        *expected,
    ]


@pytest.mark.parametrize("block_status", [403, 429, 451, 503])
def test_discover_stops_on_block_status_preserves_prior_links(
    tmp_path: Path, block_status: int
) -> None:
    env = make_env(tmp_path)
    first_url = "https://nenghua.mysteel.com/a/24010516/FIRST00000000001.html"
    first_html = f'<html><a data-mdurl="{first_url}">x</a></html>'
    session = FakeSession(
        [FakeResponse(200, first_html), FakeResponse(block_status, "blocked")]
    )
    stats = nr.discover_urls(
        start_year=2026,
        end_year=2026,
        delay=0,
        seed_path=env["seed"],
        session=session,
        out_dir=env["out"],
        project_root=env["root"],
    )
    assert len(session.calls) == 2
    assert stats["stopped"] is True
    assert str(block_status) in stats["stop_reason"]
    assert stats["stop_reason"] == stats["stopped_reason"]
    assert first_url in env["seed"].read_text(encoding="utf-8")


@pytest.mark.parametrize("keyword", ["captcha", "安全验证", "验证码", "antispider"])
def test_discover_stops_immediately_on_challenge_text(
    tmp_path: Path, keyword: str
) -> None:
    env = make_env(tmp_path)
    session = FakeSession(
        [FakeResponse(200, f"<html><body>{keyword}</body></html>")]
    )
    stats = nr.discover_urls(
        start_year=2024,
        end_year=2026,
        delay=0,
        seed_path=env["seed"],
        session=session,
        out_dir=env["out"],
        project_root=env["root"],
    )
    assert len(session.calls) == 1
    assert stats["stopped"] is True
    assert "challenge" in stats["stop_reason"]
    assert not env["seed"].exists()


def test_default_parser_and_delay_constants() -> None:
    args = nr.build_parser().parse_args([])
    assert args.max_list_pages == 10
    assert args.delay is None
    assert nr.SCAN_DELAY_DEFAULT == 0.8
    assert nr.DISCOVER_DELAY_DEFAULT == 2.5
    assert nr.MAX_LIST_PAGES_DEFAULT == 10


def test_main_default_offline_uses_globals_without_network(
    tmp_path: Path, monkeypatch
) -> None:
    env = make_env(tmp_path, trade_dates=["2026-02-25"])
    url = post_url(2, 25, "MAIN000000000001")
    write_page(env["pages_dir"], url, nr_html(2, 25, "2026-02-25 16:27:00", 14349))
    write_seed(env["seed"], [url])
    monkeypatch.setattr(nr, "PROJECT_ROOT", env["root"])
    monkeypatch.setattr(nr, "OUT_DIR", env["out"])
    monkeypatch.setattr(nr, "CACHE_DIR", env["out"] / "cache")
    monkeypatch.setattr(nr, "LIST_DIR", env["list_dir"])
    monkeypatch.setattr(nr, "PAGES_DIR", env["pages_dir"])
    monkeypatch.setattr(nr, "EVIDENCE_DIR", env["evidence_dir"])
    monkeypatch.setattr(nr, "SEED_PATH", env["seed"])
    monkeypatch.setattr(nr, "SEED_FILE", env["seed"])
    monkeypatch.setattr(nr, "ACCEPTED_PATH", env["accepted"])
    monkeypatch.setattr(nr, "PRIOR_ACCEPTED", env["accepted"])
    monkeypatch.setattr(nr, "RETURNS_PATH", env["returns"])
    monkeypatch.setattr(nr, "REAL_RETURNS_PATH", env["returns"])
    monkeypatch.setattr(nr, "QUOTES_PATH", env["out"] / "quotes.csv")
    monkeypatch.setattr(nr, "REFERENCES_PATH", env["out"] / "references.csv")
    monkeypatch.setattr(nr, "AUDIT_PATH", env["out"] / "audit.json")

    def fail_session():
        raise AssertionError("offline default must not create HTTP session")

    monkeypatch.setattr(nr, "make_session", fail_session)
    assert nr.main([]) == 0
    assert (env["out"] / "quotes.csv").exists()
    assert (env["out"] / "references.csv").exists()
    assert (env["out"] / "audit.json").exists()
    quotes = read_csv(env["out"] / "quotes.csv")
    assert len(quotes) == 1
    assert quotes[0]["spot_price"] == "14349"
    assert (env["root"] / quotes[0]["evidence"]).exists()


def test_make_session_disables_environment_proxies() -> None:
    session = nr.make_session()
    assert session.trust_env is False
    assert "User-Agent" in session.headers
