"""Focused offline tests for scripts/spot8_ox.py (suffix ox)."""

from __future__ import annotations

import datetime as dt
import json
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import spot8_ox as ox  # noqa: E402


def test_previous_accepted_defaults_to_verified_rows():
    assert ox.PREV_ACCEPTED == (
        ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
    )


def item(ts: str, title: str, profile: str, nid: str = "N1") -> dict:
    pub = dt.datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=ox.CHINA_TZ)
    return {"newsId": nid, "pubDate": int(pub.timestamp()), "title": title, "profile": profile}


def test_parse_shanxi_index_uses_regional_value_not_composite():
    it = item(
        "2026-12-23 16:10:00",
        "12月23日氧化铝现货指数全线上涨",
        "12月23日SMM氧化铝指数报2641.03元/吨；"
        "SMM山东氧化铝指数报2626.51元/吨；"
        "SMM山西氧化铝指数报2659.75元/吨。",
    )
    r = ox.parse_item(it, "data/raw/rolling/spot8/ox/cache/x.html", dt.date(2024, 1, 2), dt.date(2026, 12, 25))
    assert r["ok"] is True
    assert r["price"] == 2659.75
    assert r["observation"]["spot_price"] == "2659.75"
    assert r["observation"]["location"] == "山西"
    assert "SMM山西氧化铝指数" in r["observation"]["grade"]
    assert r["observation"]["published_at"] == "2026-12-23 16:10:00"


def test_parse_rejects_after_18_and_stale_or_mismatched_dates():
    profile = "12月23日SMM山西氧化铝指数报2659.75元/吨。"
    after = item("2026-12-23 18:00:01", "12月23日氧化铝现货", profile)
    r = ox.parse_item(after, "data/raw/rolling/spot8/ox/cache/x.html", dt.date(2024, 1, 2), dt.date(2026, 12, 25))
    assert r["ok"] is False and r["reason"] == "published_after_1800"
    assert r["price"] == 2659.75

    stale = item(
        "2026-12-23 11:00:00",
        "12月23日氧化铝现货",
        "昨日SMM山西氧化铝指数报2659.75元/吨。",
    )
    r = ox.parse_item(stale, "data/raw/rolling/spot8/ox/cache/x.html", dt.date(2024, 1, 2), dt.date(2026, 12, 25))
    assert r["ok"] is False and r["reason"] == "stale_or_weekly_wording"

    wrong_day = item(
        "2026-12-23 11:00:00",
        "12月22日氧化铝现货",
        "12月22日SMM山西氧化铝指数报2659.75元/吨。",
    )
    r = ox.parse_item(wrong_day, "data/raw/rolling/spot8/ox/cache/x.html", dt.date(2024, 1, 2), dt.date(2026, 12, 25))
    assert r["ok"] is False and r["reason"] == "title_date_mismatch"

    national_only = item(
        "2026-12-23 11:00:00",
        "12月23日氧化铝现货",
        "12月23日SMM氧化铝指数报2641.03元/吨。",
    )
    r = ox.parse_item(national_only, "data/raw/rolling/spot8/ox/cache/x.html", dt.date(2024, 1, 2), dt.date(2026, 12, 25))
    assert r["ok"] is False and r["reason"] == "missing_smm_shanxi_index"


def test_build_filters_approved_and_non_trading_days(monkeypatch):
    base = ROOT / "logs" / "team-continuity" / "ox" / "_pytest_tmp" / uuid.uuid4().hex
    base.mkdir(parents=True, exist_ok=True)
    try:
        monkeypatch.setattr(ox, "ROOT", base)
        cache_root = base / "data" / "raw" / "rolling" / "spot8" / "ox" / "cache"
        monkeypatch.setattr(ox, "CACHE", cache_root)
        monkeypatch.setattr(ox, "PREV_ACCEPTED", base / "accepted.csv")
        monkeypatch.setattr(ox, "REAL_RETURNS", base / "real.parquet")
        (base / "accepted.csv").write_text("symbol,trade_date\nao,2026-12-22\n", encoding="utf-8")
        import pandas as pd

        pd.DataFrame({"trade_date": ["2026-12-21", "2026-12-23"]}).to_parquet(base / "real.parquet")
        cp = cache_root / "term" / "p001.html"
        cp.parent.mkdir(parents=True)
        items = [
            item("2026-12-21 11:00:00", "12月21日氧化铝", "12月21日SMM山西氧化铝指数报2654.74元/吨。", "A"),
            item("2026-12-22 11:00:00", "12月22日氧化铝", "12月22日SMM山西氧化铝指数报2650.00元/吨。", "B"),
            item("2026-12-23 11:00:00", "12月23日氧化铝", "12月23日SMM山西氧化铝指数报2659.75元/吨。", "C"),
        ]
        data = {"props": {"pageProps": {"searchListProps": {"newsListList": items, "length": 3}}}}
        cp.write_text(
            '<script id="__NEXT_DATA__" type="application/json">'
            + json.dumps(data, ensure_ascii=False)
            + "</script>",
            encoding="utf-8",
        )
        res = ox.build(dt.date(2024, 1, 2), dt.date(2026, 12, 25))
        assert [q["trade_date"] for q in res["quotes"]] == ["2026-12-21", "2026-12-23"]
        assert all(q["trade_date"] != "2026-12-22" for q in res["quotes"])
        assert res["quotes"][0]["evidence"] == "data/raw/rolling/spot8/ox/cache/term/p001.html"
        ox.validate(res["quotes"], res["approved"])
    finally:
        import shutil

        shutil.rmtree(base, ignore_errors=True)
