"""Offline tests for scripts/spot8_pk_spot.py (Worker C suffix pk_spot)."""

from __future__ import annotations

import csv
import json
import sys
from decimal import Decimal
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import spot8_pk_spot as pk  # noqa: E402
import spot8_screened as ss  # noqa: E402


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_lines(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")


def exact_sentence(price: str) -> str:
    return f"{ss.PK_PHRASE}{price}元/吨、稳定，以质论价"


@pytest.fixture()
def env(tmp_path, monkeypatch):
    root = tmp_path
    raw = root / "data" / "raw" / "rolling" / "spot8"
    out = raw / "pk_spot"
    cache_yinhe = out / "cache" / "yinhe"
    cache_10jqka = out / "cache" / "10jqka"
    config = root / "config" / "spot8_seeds"
    for directory in (
        cache_yinhe,
        cache_10jqka,
        config,
        raw / "verified",
        root / "data" / "processed" / "rolling",
    ):
        directory.mkdir(parents=True, exist_ok=True)
    trade_days = {
        "2026-12-24",
        "2026-12-23",
        "2026-12-22",
        "2026-12-01",
        "2026-01-02",
        "2026-01-05",
        "2026-01-06",
        "2026-01-07",
        "2026-01-09",
        "2026-02-02",
        "2026-02-03",
        "2026-02-04",
        "2026-03-02",
        "2026-03-03",
        "2026-03-04",
        "2026-03-05",
        "2026-03-06",
        "2026-03-09",
        "2026-04-01",
        "2026-04-02",
        "2026-04-03",
        "2026-04-04",
        "2026-04-07",
        "2026-04-08",
    }
    monkeypatch.setattr(pk, "PROJECT_ROOT", root)
    monkeypatch.setattr(pk, "RAW_ROOT", raw)
    monkeypatch.setattr(pk, "OUT_DIR", out)
    monkeypatch.setattr(pk, "CACHE_YINHE_DIR", cache_yinhe)
    monkeypatch.setattr(pk, "CACHE_10JQKA_DIR", cache_10jqka)
    monkeypatch.setattr(pk, "SEED_YINHE_CONFIG", config / "pk_yinhe.txt")
    monkeypatch.setattr(pk, "SEED_10JQKA_CONFIG", config / "pk_10jqka.txt")
    monkeypatch.setattr(pk, "ACCEPTED_ROWS", raw / "verified" / "accepted_rows.csv")
    monkeypatch.setattr(
        pk,
        "TRADE_DAYS_PATH",
        root / "data" / "processed" / "rolling" / "real_returns.parquet",
    )
    monkeypatch.setattr(pk, "QUOTES_PATH", out / "quotes.csv")
    monkeypatch.setattr(pk, "SERIES_PATH", out / "series_10jqka_linyi45.csv")
    monkeypatch.setattr(pk, "OVERLAP_AUDIT_PATH", out / "overlap_audit.json")
    monkeypatch.setattr(pk, "REFERENCES_PATH", out / "references.csv")
    monkeypatch.setattr(pk, "AUDIT_PATH", out / "audit.json")
    monkeypatch.setattr(pk, "load_trade_days", lambda: set(trade_days))
    box = {
        "root": root,
        "out": out,
        "cache_yinhe": cache_yinhe,
        "cache_10jqka": cache_10jqka,
        "config": config,
        "trade_days": trade_days,
    }
    yield box


def yinhe_seed_url(date: str, key: str, host: str = "goodsfu.10jqka.com.cn") -> str:
    return f"https://{host}/{date.replace('-', '')}/{key}.shtml"


def yinhe_article_html(
    time_text: str,
    sentence: str,
    source: str = "银河期货",
    canonical: str | None = None,
    title: str = "黑色农早评",
) -> str:
    canonical_tag = (
        f'<link rel="canonical" href="{canonical}">' if canonical else ""
    )
    return (
        f"<html><head>{canonical_tag}<title>{title}</title></head><body>"
        f"<h1>{title}</h1><div>{time_text}</div><div>来源：{source}</div>"
        f"<p>1.花生现货稳定。2.{sentence}</p></body></html>"
    )


def write_yinhe_article(
    env,
    date: str,
    key: str,
    time_text: str,
    sentence: str,
    *,
    source: str = "银河期货",
    host: str = "goodsfu.10jqka.com.cn",
    canonical: str | None = None,
) -> str:
    url = yinhe_seed_url(date, key, host=host)
    content = yinhe_article_html(
        time_text,
        sentence,
        source=source,
        canonical=canonical,
    )
    (env["cache_yinhe"] / f"{pk.article_key(url)}.html").write_text(
        content, encoding="utf-8"
    )
    return url


def write_sina_article(
    env,
    date: str,
    doc_id: str,
    time_hms: str,
    sentence: str,
    *,
    author: str = "银河期货",
) -> str:
    url = (
        "https://finance.sina.com.cn/money/future/fmnews/"
        f"{date}/doc-{doc_id}.shtml"
    )
    content = (
        "<html><head>"
        f'<meta property="bytedance:published_time" '
        f'content="{date}T{time_hms}+08:00">'
        f'<meta name="weibo: article:create_at" content="{date} {time_hms}">'
        f'<meta property="article:author" content="{author}">'
        "<title>花生早评</title></head><body>"
        f"<p>（来源：{author}）</p><p>2.{sentence}</p></body></html>"
    )
    (env["cache_yinhe"] / f"{pk.article_key(url)}.html").write_text(
        content, encoding="utf-8"
    )
    return url


def write_yinhe_seeds(env, urls: list[str]) -> None:
    write_lines(env["config"] / "pk_yinhe.txt", urls)


def write_linyi_seeds(env, urls: list[str]) -> None:
    write_lines(env["config"] / "pk_10jqka.txt", urls)


def linyi_seed_url(date: str, key: str, *, mobile: bool = False) -> str:
    if mobile:
        return f"https://m.10jqka.com.cn/{key}_futures/"
    return f"https://news.10jqka.com.cn/{date.replace('-', '')}/{key}.shtml"


def linyi_table_html(
    article_dt: str | None,
    update_dt: str | None = None,
    rows: list[tuple[str, str, str, str]] | None = None,
    *,
    header: tuple[str, str, str, str] = ("品名及规格", "地区", "现货均价", "涨跌"),
) -> str:
    if rows is None:
        rows = [
            ("花生米（含油≥45%）", "山东临沂", "7800", "-20"),
            ("花生米（含油≥45%）", "山东青岛", "7900", "0"),
        ]
    script = ""
    if article_dt is not None:
        script = (
            "<script>window.__DATA__ = {"
            f'"article_dt": "{article_dt}"'
            + (f', "update_dt": "{update_dt}"' if update_dt else "")
            + "};</script>"
        )
    header_html = "".join(f"<th>{cell}</th>" for cell in header)
    rows_html = "".join(
        "<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>"
        for row in rows
    )
    return (
        "<html><head><title>各地区花生现货价格汇总</title></head><body>"
        f"{script}<h1>各地区花生现货价格汇总</h1>"
        f"<table><tr>{header_html}</tr>{rows_html}</table>"
        "</body></html>"
    )


def write_linyi_article(env, url: str, html: str) -> str:
    (env["cache_10jqka"] / f"{pk.article_key(url)}.html").write_text(
        html, encoding="utf-8"
    )
    return url


def test_yinhe_exact_quote_and_old_phrase_separation(env):
    u_exact = write_yinhe_article(
        env,
        "2026-12-24",
        "c100",
        "2026-12-24 10:52:13",
        exact_sentence("7765"),
    )
    u_old = write_yinhe_article(
        env,
        "2026-12-22",
        "c101",
        "2026-12-22 10:13:41",
        f"{pk.OLD_PHRASE}7575元/吨、稳定",
    )
    u_late = write_yinhe_article(
        env,
        "2026-12-24",
        "c102",
        "2026-12-24 19:00:00",
        exact_sentence("8000"),
    )
    write_yinhe_seeds(env, [u_exact, u_old, u_late])
    result = pk.collect()
    quotes = result["quotes"]
    assert len(quotes) == 1
    quote = quotes[0]
    assert quote["symbol"] == "PK"
    assert quote["trade_date"] == "2026-12-24"
    assert quote["spot_price"] == "7765"
    assert quote["unit"] == "CNY/t"
    assert quote["published_at"] == "2026-12-24 10:52:13"
    assert quote["source"] == pk.PK_SOURCE
    assert quote["grade"] == pk.PK_GRADE
    assert quote["location"] == "全国"
    assert quote["tax"] == "未注明"
    assert quote["evidence"] == (
        "data/raw/rolling/spot8/pk_spot/cache/yinhe/c100.html"
    )
    references = result["references"]
    old_refs = [row for row in references if row["source"] == pk.OLD_SOURCE]
    assert len(old_refs) == 1
    assert old_refs[0]["trade_date"] == "2026-12-22"
    assert old_refs[0]["spot_price"] == "7575"
    assert pk.OLD_PHRASE in old_refs[0]["grade"]
    assert any("after 18:00" in row["reason"] for row in references)
    assert all(row["trade_date"] != "2026-12-22" for row in quotes)
    assert result["series_linyi45"] == []
    assert result["audit"]["checks"]["no_old_price_in_quotes"] is True
    assert result["audit"]["checks"]["quotes_only_exact_yinhe_source"] is True
    assert result["audit"]["checks"]["no_overlap_with_accepted_pk_rows"] is True


def test_yinhe_sina_and_mobile_canonical_quotes(env):
    u_sina = write_sina_article(
        env,
        "2026-12-01",
        "inkarhhe7465518",
        "14:34:13",
        exact_sentence("7761"),
    )
    u_mobile = write_yinhe_article(
        env,
        "2026-12-22",
        "c301",
        "2026-12-22 09:00:00",
        exact_sentence("7700"),
        host="m.10jqka.com.cn",
        canonical=yinhe_seed_url("2026-12-22", "c301"),
    )
    write_yinhe_seeds(env, [u_sina, u_mobile])
    result = pk.collect()
    quotes = {row["trade_date"]: row for row in result["quotes"]}
    assert set(quotes) == {"2026-12-01", "2026-12-22"}
    sina_quote = quotes["2026-12-01"]
    assert sina_quote["spot_price"] == "7761"
    assert sina_quote["published_at"] == "2026-12-01 14:34:13"
    assert sina_quote["url"] == u_sina
    assert sina_quote["evidence"].endswith(
        "pk_spot/cache/yinhe/doc-inkarhhe7465518.html"
    )
    mobile_quote = quotes["2026-12-22"]
    assert mobile_quote["spot_price"] == "7700"
    assert mobile_quote["url"] == yinhe_seed_url("2026-12-22", "c301")
    assert mobile_quote["evidence"].endswith("pk_spot/cache/yinhe/c301.html")


def test_yinhe_rejects_stale_nontrading_mismatch_attribution_missing(env):
    u_stale = write_yinhe_article(
        env,
        "2026-12-24",
        "c300",
        "2026-12-24 09:00:00",
        "昨日" + exact_sentence("7000"),
    )
    u_weekend = write_yinhe_article(
        env,
        "2026-12-27",
        "c301",
        "2026-12-27 09:00:00",
        exact_sentence("7001"),
    )
    u_mismatch = write_yinhe_article(
        env,
        "2026-12-23",
        "c302",
        "2026-12-24 09:00:00",
        exact_sentence("7002"),
    )
    u_attr = write_yinhe_article(
        env,
        "2026-12-22",
        "c303",
        "2026-12-22 09:00:00",
        exact_sentence("7003"),
        source="其他期货",
    )
    u_missing = yinhe_seed_url("2026-12-23", "c304")
    u_no_exact = write_yinhe_article(
        env,
        "2026-12-01",
        "c305",
        "2026-12-01 09:00:00",
        "花生现货稳定，以质论价",
    )
    write_yinhe_seeds(
        env,
        [u_stale, u_weekend, u_mismatch, u_attr, u_missing, u_no_exact],
    )
    result = pk.collect()
    assert result["quotes"] == []
    reasons = " | ".join(row["reason"] for row in result["references"])
    assert "stale" in reasons
    assert "not a real_returns trading day" in reasons
    assert "differs from URL date" in reasons
    assert "not attributed to 银河期货" in reasons
    assert "unavailable in cache" in reasons
    assert "no exact 全国期货交割标准一级油料米均价" in reasons


def test_yinhe_skips_accepted_pk_dates_except_own_prefix(env):
    fields = list(ss.QUOTE_FIELDS)
    write_csv(
        env["root"] / "data" / "raw" / "rolling" / "spot8" / "verified"
        / "accepted_rows.csv",
        [
            {
                "symbol": "PK",
                "trade_date": "2026-12-24",
                "spot_price": "7760",
                "unit": "CNY/t",
                "published_at": "2026-12-24 09:00:00",
                "source": pk.PK_SOURCE,
                "url": "https://example.invalid/accepted",
                "grade": pk.PK_GRADE,
                "location": "全国",
                "tax": "未注明",
                "evidence": "data/raw/rolling/spot8/screened/cache/pk/c1.html",
            },
            {
                "symbol": "PK",
                "trade_date": "2026-12-22",
                "spot_price": "7700",
                "unit": "CNY/t",
                "published_at": "2026-12-22 09:00:00",
                "source": pk.PK_SOURCE,
                "url": "https://example.invalid/own",
                "grade": pk.PK_GRADE,
                "location": "全国",
                "tax": "未注明",
                "evidence": (
                    "data/raw/rolling/spot8/pk_spot/cache/yinhe/c401.html"
                ),
            },
            {
                "symbol": "CJ",
                "trade_date": "2026-12-01",
                "spot_price": "10000",
                "unit": "CNY/t",
                "published_at": "2026-12-01 09:00:00",
                "source": "华泰期货",
                "url": "https://example.invalid/cj",
                "grade": "河北一级灰枣现货价格",
                "location": "河北",
                "tax": "未注明",
                "evidence": "data/raw/rolling/spot8/screened/cache/cj/c2.html",
            },
        ],
        fields,
    )
    u_blocked = write_yinhe_article(
        env,
        "2026-12-24",
        "c400",
        "2026-12-24 09:00:00",
        exact_sentence("7765"),
    )
    u_own = write_yinhe_article(
        env,
        "2026-12-22",
        "c401",
        "2026-12-22 09:00:00",
        exact_sentence("7710"),
    )
    u_cj_only_date = write_yinhe_article(
        env,
        "2026-12-01",
        "c402",
        "2026-12-01 09:00:00",
        exact_sentence("7800"),
    )
    write_yinhe_seeds(env, [u_blocked, u_own, u_cj_only_date])
    result = pk.collect()
    dates = [row["trade_date"] for row in result["quotes"]]
    assert dates == ["2026-12-01", "2026-12-22"]
    assert any(
        "already present in verified/accepted_rows.csv" in row["reason"]
        for row in result["references"]
    )
    assert result["audit"]["accepted_pk_dates_excluded"] == ["2026-12-24"]
    assert result["audit"]["checks"]["no_overlap_with_accepted_pk_rows"] is True


def test_yinhe_range_uses_midpoint_and_keeps_bounds(env):
    url = write_yinhe_article(
        env,
        "2026-12-24",
        "c500",
        "2026-12-24 10:00:00",
        f"{ss.PK_PHRASE}7700-7800元/吨、稳定",
    )
    write_yinhe_seeds(env, [url])
    result = pk.collect()
    assert len(result["quotes"]) == 1
    quote = result["quotes"][0]
    assert quote["spot_price"] == "7750"
    meta = result["quotes_meta"][0]
    assert meta["low"] == "7700"
    assert meta["high"] == "7800"
    assert meta["midpoint"] == "7750"
    assert meta["is_range"] is True


def test_linyi_series_parsed_and_never_mixed_into_quotes(env):
    yinhe_url = write_yinhe_article(
        env,
        "2026-12-24",
        "c600",
        "2026-12-24 10:52:13",
        exact_sentence("7765"),
    )
    linyi_url = linyi_seed_url("2026-01-02", "c601")
    write_linyi_article(
        env,
        linyi_url,
        linyi_table_html(
            "2026-01-02 09:00:00",
            "2026-01-02 10:30:00",
            rows=[
                ("花生米（含油≥45%）", "山东临沂", "7800", "-20"),
                ("花生米（含油≥45%）", "山东青岛", "7900", "0"),
            ],
        ),
    )
    write_yinhe_seeds(env, [yinhe_url])
    write_linyi_seeds(env, [linyi_url])
    result = pk.collect()
    quotes = result["quotes"]
    series = result["series_linyi45"]
    assert len(quotes) == 1 and quotes[0]["trade_date"] == "2026-12-24"
    assert quotes[0]["source"] == pk.PK_SOURCE
    assert len(series) == 1
    row = series[0]
    assert row["symbol"] == "PK"
    assert row["trade_date"] == "2026-01-02"
    assert row["spot_price"] == "7800"
    assert row["unit"] == "CNY/t"
    assert row["published_at"] == "2026-01-02 10:30:00"
    assert row["source"] == pk.LINYI_SOURCE
    assert row["url"] == linyi_url
    assert row["grade"] == "花生米(含油≥45%)现货均价"
    assert row["location"] == "山东临沂"
    assert row["tax"] == "未注明"
    assert row["evidence"] == (
        "data/raw/rolling/spot8/pk_spot/cache/10jqka/c601.html"
    )
    assert all(row["source"] != pk.LINYI_SOURCE for row in quotes)
    assert all(row["trade_date"] != "2026-12-24" for row in series)
    checks = result["audit"]["checks"]
    assert checks["quotes_evidence_under_yinhe_cache"] is True
    assert checks["series_evidence_under_10jqka_cache"] is True
    assert checks["series_never_mixed_into_quotes"] is True
    assert checks["all_evidence_under_pk_spot"] is True
    assert checks["all_pre_1800"] is True
    assert checks["all_trading_days"] is True
    overlap = result["overlap_audit"]
    assert overlap["overlap_count"] == 0
    assert overlap["spread"]["mean"] is None
    assert overlap["direction_sign_agreement"]["same_direction_rate"] is None


def test_linyi_time_lock_requires_same_day_and_cutoff(env):
    u_late = linyi_seed_url("2026-02-02", "c700")
    write_linyi_article(
        env,
        u_late,
        linyi_table_html("2026-02-02 09:00:00", "2026-02-02 18:00:01"),
    )
    u_next_day = linyi_seed_url("2026-02-03", "c701")
    write_linyi_article(
        env,
        u_next_day,
        linyi_table_html("2026-02-03 09:00:00", "2026-02-04 08:00:00"),
    )
    u_missing_dt = linyi_seed_url("2026-02-04", "c702")
    write_linyi_article(env, u_missing_dt, linyi_table_html(None))
    u_boundary = linyi_seed_url("2026-02-04", "c703")
    write_linyi_article(
        env,
        u_boundary,
        linyi_table_html("2026-02-04 09:00:00", "2026-02-04 18:00:00"),
    )
    write_linyi_seeds(env, [u_late, u_next_day, u_missing_dt, u_boundary])
    result = pk.collect()
    assert [row["trade_date"] for row in result["series_linyi45"]] == [
        "2026-02-04"
    ]
    assert result["series_linyi45"][0]["published_at"] == "2026-02-04 18:00:00"
    assert result["series_linyi45"][0]["spot_price"] == "7800"
    reasons = " | ".join(row["reason"] for row in result["references"])
    assert "after 18:00 cutoff" in reasons
    assert "not same-day" in reasons
    assert "missing article_dt" in reasons


def test_linyi_row_matching_price_bounds_and_conflicts(env):
    cases = [
        ("2026-03-02", "c710", [("花生米(含油≥45%)", "山东临沂", "3999", "0")]),
        ("2026-03-03", "c711", [("花生米(含油≥45%)", "山东临沂", "15001", "0")]),
        ("2026-03-04", "c712", [("花生米(含油≥45%)", "山东青岛", "7800", "0")]),
        (
            "2026-03-05",
            "c713",
            [
                ("花生米(含油≥45%)", "山东临沂", "7800", "0"),
                ("花生米(含油≥45%)", "山东临沂", "7810", "0"),
            ],
        ),
        ("2026-03-06", "c714", [("花生米(含油≥45%)", "山东临沂", "15000", "0")]),
        ("2026-03-09", "c715", [("花生米(含油≥45%)", "山东临沂", "4000", "0")]),
    ]
    urls = []
    for date, key, rows in cases:
        url = linyi_seed_url(date, key)
        write_linyi_article(
            env,
            url,
            linyi_table_html(f"{date} 09:00:00", f"{date} 09:30:00", rows=rows),
        )
        urls.append(url)
    write_linyi_seeds(env, urls)
    result = pk.collect()
    series = result["series_linyi45"]
    assert [(row["trade_date"], row["spot_price"]) for row in series] == [
        ("2026-03-06", "15000"),
        ("2026-03-09", "4000"),
    ]
    reasons = [row["reason"] for row in result["references"]]
    assert sum("outside [4000, 15000]" in reason for reason in reasons) == 2
    assert any("no exact 花生米(含油≥45%) 山东临沂 table row" in reason
               for reason in reasons)
    assert any("conflicting 山东临沂 prices" in reason for reason in reasons)


def test_linyi_mobile_desktop_url_date_missing_cache_and_nontrading(env):
    u_mobile = linyi_seed_url("2026-04-01", "m801", mobile=True)
    write_linyi_article(
        env,
        u_mobile,
        linyi_table_html("2026-04-01 09:00:00", "2026-04-01 09:30:00"),
    )
    u_mismatch = linyi_seed_url("2026-04-02", "c802")
    write_linyi_article(
        env,
        u_mismatch,
        linyi_table_html("2026-04-03 09:00:00", "2026-04-03 09:30:00"),
    )
    u_missing = linyi_seed_url("2026-04-06", "c803")
    u_nontrading = linyi_seed_url("2026-04-05", "c804")
    write_linyi_article(
        env,
        u_nontrading,
        linyi_table_html("2026-04-05 09:00:00", "2026-04-05 09:30:00"),
    )
    write_linyi_seeds(env, [u_mobile, u_mismatch, u_missing, u_nontrading])
    result = pk.collect()
    series = result["series_linyi45"]
    assert len(series) == 1
    row = series[0]
    assert row["trade_date"] == "2026-04-01"
    assert row["url"] == u_mobile
    assert row["evidence"] == (
        "data/raw/rolling/spot8/pk_spot/cache/10jqka/m801_futures.html"
    )
    reasons = " | ".join(item["reason"] for item in result["references"])
    assert "differs from URL date" in reasons
    assert "unavailable in cache" in reasons
    assert "not a real_returns trading day" in reasons


def test_linyi_duplicate_same_day_keeps_earliest_and_logs_conflict(env):
    u_early = linyi_seed_url("2026-04-07", "c810")
    u_late = linyi_seed_url("2026-04-07", "c811")
    write_linyi_article(
        env,
        u_early,
        linyi_table_html(
            "2026-04-07 09:00:00",
            "2026-04-07 09:30:00",
            rows=[("花生米(含油≥45%)", "山东临沂", "7800", "0")],
        ),
    )
    write_linyi_article(
        env,
        u_late,
        linyi_table_html(
            "2026-04-07 10:00:00",
            "2026-04-07 10:30:00",
            rows=[("花生米(含油≥45%)", "山东临沂", "7810", "0")],
        ),
    )
    write_linyi_seeds(env, [u_late, u_early])
    result = pk.collect()
    assert len(result["series_linyi45"]) == 1
    kept = result["series_linyi45"][0]
    assert kept["spot_price"] == "7800"
    assert kept["published_at"] == "2026-04-07 09:30:00"
    assert any(
        "conflicting same-day price" in row["reason"]
        for row in result["references"]
    )


def _accepted_pk_row(date: str, price: str, evidence: str) -> dict:
    return {
        "symbol": "PK",
        "trade_date": date,
        "spot_price": price,
        "unit": "CNY/t",
        "published_at": f"{date} 09:30:00",
        "source": pk.PK_SOURCE,
        "url": f"https://example.invalid/{date}",
        "grade": pk.PK_GRADE,
        "location": "全国",
        "tax": "未注明",
        "evidence": evidence,
    }


def test_overlap_audit_statistics_and_direction_sign(env):
    accepted_rows = [
        _accepted_pk_row(
            "2026-01-02",
            "7700",
            "data/raw/rolling/spot8/screened/cache/pk/c1.html",
        ),
        _accepted_pk_row(
            "2026-01-05",
            "7800",
            "data/raw/rolling/spot8/screened/cache/pk/c2.html",
        ),
        _accepted_pk_row(
            "2026-01-06",
            "7900",
            "data/raw/rolling/spot8/screened/cache/pk/c3.html",
        ),
        _accepted_pk_row(
            "2026-01-07",
            "8000",
            "data/raw/rolling/spot8/screened/cache/pk/c4.html",
        ),
        _accepted_pk_row(
            "2026-01-08",
            "8100",
            "data/raw/rolling/spot8/screened/cache/pk/c5.html",
        ),
    ]
    accepted_rows.append(
        {
            **_accepted_pk_row(
                "2026-01-02",
                "10000",
                "data/raw/rolling/spot8/screened/cache/cj/c6.html",
            ),
            "symbol": "CJ",
        }
    )
    write_csv(
        env["root"] / "data" / "raw" / "rolling" / "spot8" / "verified"
        / "accepted_rows.csv",
        accepted_rows,
        list(ss.QUOTE_FIELDS),
    )
    series_prices = [
        ("2026-01-02", "7750"),
        ("2026-01-05", "7850"),
        ("2026-01-06", "7880"),
        ("2026-01-07", "7870"),
        ("2026-01-09", "7900"),
    ]
    urls = []
    for index, (date, price) in enumerate(series_prices):
        url = linyi_seed_url(date, f"c{900 + index}")
        write_linyi_article(
            env,
            url,
            linyi_table_html(
                f"{date} 09:00:00",
                f"{date} 09:30:00",
                rows=[("花生米(含油≥45%)", "山东临沂", price, "0")],
            ),
        )
        urls.append(url)
    write_linyi_seeds(env, urls)
    result = pk.collect()
    overlap = result["overlap_audit"]
    assert overlap["overlap_count"] == 4
    assert overlap["overlap_dates"] == [
        "2026-01-02",
        "2026-01-05",
        "2026-01-06",
        "2026-01-07",
    ]
    assert overlap["accepted_pk_rows"] == 5
    assert overlap["spread"] == {
        "count": 4,
        "mean": -12.5,
        "median": 15.0,
        "min": -130.0,
        "max": 50.0,
    }
    assert overlap["pct_diff"]["count"] == 4
    expected_pct = [
        Decimal("50") / Decimal("7700") * Decimal("100"),
        Decimal("50") / Decimal("7800") * Decimal("100"),
        Decimal("-20") / Decimal("7900") * Decimal("100"),
        Decimal("-130") / Decimal("8000") * Decimal("100"),
    ]
    assert overlap["pct_diff"]["mean"] == pytest.approx(
        round(float(sum(expected_pct) / 4), 6)
    )
    assert overlap["pct_diff"]["min"] == pytest.approx(round(float(expected_pct[3]), 6))
    assert overlap["pct_diff"]["max"] == pytest.approx(round(float(expected_pct[0]), 6))
    direction = overlap["direction_sign_agreement"]
    assert direction["consecutive_pairs"] == 3
    assert direction["same_sign"] == 2
    assert direction["opposite_sign"] == 1
    assert direction["zero_or_missing_change"] == 0
    assert direction["same_direction_rate"] == pytest.approx(2 / 3, abs=1e-6)
    assert len(overlap["comparisons"]) == 4
    first = overlap["comparisons"][0]
    assert first["accepted_pk_price"] == "7700"
    assert first["series_linyi45_price"] == "7750"
    assert first["spread"] == "50"


class FakeResponse:
    def __init__(self, status_code: int = 200, text: str = "", url: str = ""):
        self.status_code = status_code
        self.text = text
        self.url = url
        self.encoding = "utf-8"
        self.apparent_encoding = "utf-8"


class FakeSession:
    def __init__(self, responses: list[FakeResponse] | None = None):
        self.responses = list(responses or [])
        self.calls: list[dict] = []
        self.trust_env = True

    def get(self, url: str, timeout: float | None = None):
        self.calls.append({"url": url, "timeout": timeout})
        if not self.responses:
            raise AssertionError("unexpected extra HTTP request")
        return self.responses.pop(0)


def search_result_html(urls: list[str]) -> str:
    anchors = "".join(f'<a href="{url}">{url}</a>' for url in urls)
    return f"<html><body><h3>{anchors}</h3></body></html>"


def test_discover_serial_stops_on_captcha_and_populates_seed_files(env, monkeypatch):
    queries = [
        {"kind": "yinhe", "query": "q-yinhe-1"},
        {"kind": "linyi", "query": "q-linyi-1"},
        {"kind": "yinhe", "query": "q-yinhe-captcha"},
        {"kind": "linyi", "query": "q-never-reached"},
    ]
    monkeypatch.setattr(pk, "build_discover_queries", lambda years: queries)
    yinhe_links = [
        "https://news.10jqka.com.cn/20260102/c123456.shtml",
        "https://finance.sina.com.cn/money/future/fmnews/2026-01-03/doc-inkabc123.shtml",
        "https://news.10jqka.com.cn/20231231/c999999.shtml",
    ]
    linyi_links = [
        "https://news.10jqka.com.cn/20240105/c654321.shtml",
        "https://m.10jqka.com.cn/m999_futures/",
        "https://finance.sina.com.cn/money/future/fmnews/2024-01-05/doc-ignored.shtml",
    ]
    fake = FakeSession(
        [
            FakeResponse(200, search_result_html(yinhe_links)),
            FakeResponse(200, search_result_html(linyi_links)),
            FakeResponse(200, "<html><body>请输入验证码</body></html>"),
        ]
    )
    summary = pk.run_discover(
        years=[2024, 2025, 2026],
        session=fake,
        delay=0,
        max_pages=1,
    )
    assert len(fake.calls) == 3
    assert all(call["url"].startswith("https://www.so.com/s?") for call in fake.calls)
    assert "q=" in fake.calls[0]["url"]
    assert "pn=1" in fake.calls[0]["url"]
    assert fake.trust_env is False
    assert "captcha" in summary["stopped_reason"]
    assert summary["requests_made"] == 3
    assert summary["discovered"] == {"yinhe": 2, "linyi45": 2}
    yinhe_seed = (env["config"] / "pk_yinhe.txt").read_text(encoding="utf-8")
    linyi_seed = (env["config"] / "pk_10jqka.txt").read_text(encoding="utf-8")
    assert "https://news.10jqka.com.cn/20260102/c123456.shtml" in yinhe_seed
    assert "doc-inkabc123.shtml" in yinhe_seed
    assert "20231231" not in yinhe_seed
    assert "https://news.10jqka.com.cn/20240105/c654321.shtml" in linyi_seed
    assert "https://m.10jqka.com.cn/m999_futures/" in linyi_seed
    assert "doc-ignored" not in linyi_seed


def test_discover_stops_on_http_block_and_keeps_existing_seed_entries(env):
    write_lines(
        env["config"] / "pk_yinhe.txt",
        ["https://news.10jqka.com.cn/20240101/c111.shtml"],
    )
    fake = FakeSession([FakeResponse(403, "forbidden")])
    summary = pk.run_discover(
        years=[2026],
        session=fake,
        delay=0,
        max_pages=2,
    )
    assert len(fake.calls) == 1
    assert "403" in summary["stopped_reason"]
    yinhe_seed = (env["config"] / "pk_yinhe.txt").read_text(encoding="utf-8")
    assert "20240101/c111.shtml" in yinhe_seed
    assert (env["config"] / "pk_10jqka.txt").exists()


def test_make_session_disables_environment_proxies(monkeypatch):
    # Session creation must not perform any network I/O.
    session = pk.make_session()
    assert session.trust_env is False
    assert "User-Agent" in session.headers


def test_fetch_all_serial_caches_and_canonical_mobile(env):
    existing_url = yinhe_seed_url("2026-12-24", "c900")
    (env["cache_yinhe"] / "c900.html").write_text("x" * 1200, encoding="utf-8")
    missing_url = yinhe_seed_url("2026-12-22", "c901")
    mobile_url = yinhe_seed_url("2026-12-23", "c902", host="m.10jqka.com.cn")
    canonical_url = yinhe_seed_url("2026-12-23", "c902")
    linyi_url = linyi_seed_url("2026-01-02", "c903")
    write_yinhe_seeds(env, [existing_url, missing_url, mobile_url])
    write_linyi_seeds(env, [linyi_url])
    fake = FakeSession(
        [
            FakeResponse(200, "<html>yinhe-desktop</html>", missing_url),
            FakeResponse(
                200,
                (
                    "<html><head>"
                    f'<link rel="canonical" href="{canonical_url}">'
                    "</head><body>mobile</body></html>"
                ),
                mobile_url,
            ),
            FakeResponse(200, "<html>yinhe-canonical</html>", canonical_url),
            FakeResponse(200, "<html>linyi-table</html>", linyi_url),
        ]
    )
    report = pk.fetch_all(delay=0, timeout=5, session=fake)
    requested = [call["url"] for call in fake.calls]
    assert requested == [missing_url, mobile_url, canonical_url, linyi_url]
    assert report["yinhe"]["skipped_cached"] == 1
    assert report["yinhe"]["fetched"] == 2
    assert report["yinhe"]["canonical_fetches"] == 1
    assert report["linyi45"]["fetched"] == 1
    assert (env["cache_yinhe"] / "c901.html").read_text(encoding="utf-8") == (
        "<html>yinhe-desktop</html>"
    )
    assert (env["cache_yinhe"] / "c902.html").read_text(encoding="utf-8") == (
        "<html>yinhe-canonical</html>"
    )
    assert (env["cache_10jqka"] / "c903.html").read_text(encoding="utf-8") == (
        "<html>linyi-table</html>"
    )


def test_fetch_stops_on_block_and_skips_other_source(env):
    u1 = yinhe_seed_url("2026-12-24", "c910")
    u2 = yinhe_seed_url("2026-12-22", "c911")
    linyi_url = linyi_seed_url("2026-01-02", "c912")
    write_yinhe_seeds(env, [u1, u2])
    write_linyi_seeds(env, [linyi_url])
    fake = FakeSession(
        [
            FakeResponse(200, "<html>first</html>", u1),
            FakeResponse(403, "forbidden", u2),
        ]
    )
    report = pk.fetch_all(delay=0, timeout=5, session=fake)
    assert len(fake.calls) == 2
    assert report["yinhe"]["fetched"] == 1
    assert report["yinhe"]["rejected"] == 1
    assert "403" in report["yinhe"]["stopped_reason"]
    assert report["linyi45"]["stopped_reason"] == "skipped_after_source_stop"
    assert (env["cache_yinhe"] / "c910.html").exists()
    assert not (env["cache_10jqka"] / "c912.html").exists()


def test_main_offline_default_writes_all_outputs_and_schema(env, monkeypatch):
    yinhe_url = write_yinhe_article(
        env,
        "2026-12-24",
        "c920",
        "2026-12-24 10:52:13",
        exact_sentence("7765"),
    )
    linyi_url = linyi_seed_url("2026-01-02", "c921")
    write_linyi_article(
        env,
        linyi_url,
        linyi_table_html("2026-01-02 09:00:00", "2026-01-02 10:30:00"),
    )
    write_yinhe_seeds(env, [yinhe_url, yinhe_url])
    write_linyi_seeds(env, [linyi_url])

    def fail_session():
        raise AssertionError("offline default must not create HTTP session")

    monkeypatch.setattr(pk, "make_session", fail_session)
    assert pk.main([]) == 0

    for path in (
        pk.QUOTES_PATH,
        pk.SERIES_PATH,
        pk.REFERENCES_PATH,
        pk.OVERLAP_AUDIT_PATH,
        pk.AUDIT_PATH,
    ):
        assert path.exists()
    with pk.QUOTES_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ss.QUOTE_FIELDS
        quotes = list(reader)
    assert len(quotes) == 1
    assert quotes[0]["trade_date"] == "2026-12-24"
    assert (pk.PROJECT_ROOT / quotes[0]["evidence"]).exists()
    with pk.SERIES_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ss.QUOTE_FIELDS
        series = list(reader)
    assert len(series) == 1
    assert series[0]["trade_date"] == "2026-01-02"
    assert series[0]["evidence"].startswith(
        "data/raw/rolling/spot8/pk_spot/cache/10jqka/"
    )
    with pk.REFERENCES_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ss.REFERENCE_FIELDS
    audit = json.loads(pk.AUDIT_PATH.read_text(encoding="utf-8"))
    assert audit["quotes_rows"] == 1
    assert audit["series_linyi45_rows"] == 1
    assert audit["seeds"]["yinhe"]["duplicate_urls"] == [yinhe_url]
    assert audit["checks"]["all_evidence_under_pk_spot"] is True
    overlap = json.loads(pk.OVERLAP_AUDIT_PATH.read_text(encoding="utf-8"))
    assert overlap["overlap_count"] == 0
    assert overlap["series_file"].endswith("series_10jqka_linyi45.csv")
