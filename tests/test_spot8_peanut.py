"""Focused offline tests for scripts/spot8_peanut.py (Step H, suffix peanut)."""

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

import spot8_peanut as sp  # noqa: E402
import spot8_screened as ss  # noqa: E402


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def article_html(time_text: str, sentence: str, source: str = "银河期货") -> str:
    return (
        "<html><head><title>黑色农早评</title></head><body>"
        f"<div>{time_text}</div><div>{source}</div>"
        f"<p>1.花生现货稳定。2.{sentence}</p></body></html>"
    )


def exact_sentence(price: str) -> str:
    return f"{ss.PK_PHRASE}{price}元/吨、稳定，以质论价"


@pytest.fixture()
def env(monkeypatch):
    base = PROJECT_ROOT / "logs" / "team-continuity" / "peanut" / "_pytest_tmp"
    root = base / uuid.uuid4().hex
    raw = root / "data" / "raw" / "rolling" / "spot8"
    out = raw / "peanut"
    cache = out / "cache"
    for directory in (cache, root / "config" / "spot8_seeds",
                      root / "logs" / "team-continuity",
                      raw / "screened", raw / "verified"):
        directory.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(sp, "PROJECT_ROOT", root)
    monkeypatch.setattr(sp, "RAW_ROOT", raw)
    monkeypatch.setattr(sp, "OUT_DIR", out)
    monkeypatch.setattr(sp, "CACHE_DIR", cache)
    monkeypatch.setattr(sp, "SEED_RAW", out / "pkextra.txt")
    monkeypatch.setattr(sp, "SEED_LOG", root / "logs" / "team-continuity" / "pkextra.txt")
    monkeypatch.setattr(sp, "PRIOR_CONFIG_DIR", root / "config" / "spot8_seeds")
    monkeypatch.setattr(sp, "PRIOR_PKMORE", raw / "screened" / "pkmore.txt")
    monkeypatch.setattr(sp, "ACCEPTED_ROWS", raw / "verified" / "accepted_rows.csv")
    monkeypatch.setattr(sp, "TRADE_DAYS_PATH", root / "real_returns.parquet")
    monkeypatch.setattr(sp, "QUOTES_PATH", out / "quotes.csv")
    monkeypatch.setattr(sp, "REFERENCES_PATH", out / "references.csv")
    monkeypatch.setattr(sp, "OIL_MILL_PATH", out / "oil_mill_reference.csv")
    monkeypatch.setattr(sp, "METADATA_PATH", out / "raw_metadata.json")
    monkeypatch.setattr(sp, "AUDIT_PATH", out / "audit.json")
    trade_days = {"2026-10-22", "2026-10-26", "2026-11-02", "2026-12-24"}
    monkeypatch.setattr(sp, "load_trade_days", lambda: trade_days)
    monkeypatch.setattr(ss, "PROJECT_ROOT", root)
    try:
        yield root, out, cache
    finally:
        shutil.rmtree(root, ignore_errors=True)


def seed_url(date: str, aid: str) -> str:
    return f"https://goodsfu.10jqka.com.cn/{date.replace('-', '')}/{aid}.shtml"


def write_seeds(env, urls: list[str]) -> None:
    root, _, _ = env
    (root / "logs" / "team-continuity" / "pkextra.txt").write_text(
        "\n".join(urls) + "\n", encoding="utf-8"
    )


def write_config_seeds(env, urls: list[str]) -> None:
    root, _, _ = env
    (root / "config" / "spot8_seeds" / "peanut.txt").write_text(
        "\n".join(urls) + "\n", encoding="utf-8"
    )


def test_seed_config_precedence_and_raw_cache_fallback(env):
    root, out, _ = env
    config_url = seed_url("2026-12-24", "c500")
    log_url = seed_url("2026-12-24", "c501")
    write_config_seeds(env, [config_url])
    write_seeds(env, [log_url])
    assert sp.load_seed_urls() == [config_url]
    assert (out / "pkextra.txt").read_text(encoding="utf-8").strip() == config_url

    (root / "config" / "spot8_seeds" / "peanut.txt").unlink()
    cached_url = seed_url("2026-12-24", "c502")
    (out / "pkextra.txt").write_text(cached_url + "\n", encoding="utf-8")
    assert sp.load_seed_urls(copy_to_raw=False) == [cached_url]


def write_article(env, date: str, aid: str, time_text: str, sentence: str,
                  source: str = "银河期货") -> str:
    _, _, cache = env
    target = cache / f"{aid}.html"
    target.write_text(article_html(time_text, sentence, source), encoding="utf-8")
    return seed_url(date, aid)


def test_exact_quote_and_old_phrase_separate(env):
    u1 = write_article(env, "2026-12-24", "c100", "2026-12-24 10:52:13",
                       exact_sentence("7765"))
    u2 = write_article(env, "2026-10-22", "c101", "2026-10-22 10:13:41",
                       f"{sp.OLD_PHRASE}7575元/吨、稳定")
    u3 = write_article(env, "2026-12-24", "c102", "2026-12-24 19:00:00",
                       exact_sentence("8000"))
    write_seeds(env, [u1, u2, u3])
    result = sp.collect()
    quotes = result["quotes"]
    assert len(quotes) == 1
    quote = quotes[0]
    assert quote["symbol"] == "PK"
    assert quote["trade_date"] == "2026-12-24"
    assert quote["spot_price"] == "7765"
    assert quote["published_at"] == "2026-12-24 10:52:13"
    assert quote["evidence"] == "data/raw/rolling/spot8/peanut/cache/c100.html"
    old = result["oil_mill_references"]
    assert len(old) == 1
    assert old[0]["trade_date"] == "2026-10-22"
    assert old[0]["spot_price"] == "7575"
    assert sp.OLD_PHRASE in old[0]["grade"]
    assert "old" in old[0]["source"] or "旧口径" in old[0]["source"]
    assert all("2026-10-22" != q["trade_date"] for q in quotes)
    assert all(r["trade_date"] != "2026-12-24" or "after 18:00" in r["reason"]
               for r in result["references"] if r["url"] == u3)
    assert any("after 18:00" in r["reason"] for r in result["references"])
    assert result["audit"]["checks"]["all_pre_1800"] is True
    assert result["audit"]["checks"]["no_old_price_in_quotes"] is True


def test_dedup_prior_config_pkmore_and_accepted(env):
    root, out, _ = env
    url_prior_cfg = seed_url("2026-10-26", "c200")
    url_prior_more = seed_url("2026-10-28", "c201")
    (root / "config" / "spot8_seeds" / "s_pk.txt").write_text(
        url_prior_cfg + "\n", encoding="utf-8")
    (root / "data" / "raw" / "rolling" / "spot8" / "screened" / "pkmore.txt").write_text(
        url_prior_more + "\n", encoding="utf-8")

    url_acc = write_article(env, "2026-12-24", "c202", "2026-12-24 09:00:00",
                            exact_sentence("7700"))
    url_overlap = write_article(env, "2026-12-24", "c203", "2026-12-24 09:10:00",
                                exact_sentence("7701"))
    write_csv(
        sp.ACCEPTED_ROWS,
        [{"symbol": "PK", "trade_date": "2026-12-24", "spot_price": "7700",
          "unit": "CNY/t", "published_at": "2026-12-24 09:00:00",
          "source": "x", "url": url_acc, "grade": ss.PK_GRADE,
          "location": ss.PK_LOCATION, "tax": "未注明",
          "evidence": "data/raw/rolling/spot8/peanut/cache/c202.html"}],
        ["symbol", "trade_date", "spot_price", "unit", "published_at", "source",
         "url", "grade", "location", "tax", "evidence"],
    )
    write_seeds(env, [url_prior_cfg, url_prior_more, url_acc, url_acc, url_overlap])
    result = sp.collect()
    assert result["quotes"] == []
    seeds = result["audit"]["seeds"]
    assert len(seeds["duplicate_urls"]) == 1
    assert len(seeds["skipped_accepted"]) == 1
    assert len(seeds["skipped_prior"]) == 2
    assert seeds["processed_new"] == 1
    assert any("already present in verified/accepted_rows.csv" in r["reason"]
               for r in result["references"])


def test_reject_stale_nontrading_mismatch_attribution(env):
    u_stale = write_article(env, "2026-12-24", "c300", "2026-12-24 09:00:00",
                            "昨日" + exact_sentence("7000"))
    u_weekend = write_article(env, "2026-12-27", "c301", "2026-12-27 09:00:00",
                              exact_sentence("7001"))
    u_mismatch = write_article(env, "2026-12-23", "c302", "2026-12-24 09:00:00",
                               exact_sentence("7002"))
    u_attr = write_article(env, "2026-12-24", "c303", "2026-12-24 09:00:00",
                           exact_sentence("7003"), source="其他期货")
    u_missing = seed_url("2026-12-15", "c304")
    write_seeds(env, [u_stale, u_weekend, u_mismatch, u_attr, u_missing])
    result = sp.collect()
    assert result["quotes"] == []
    reasons = " | ".join(r["reason"] for r in result["references"])
    assert "stale" in reasons
    assert "not a real_returns trading day" in reasons
    assert "differs from URL date" in reasons
    assert "not attributed to 银河期货" in reasons
    assert "unavailable in cache" in reasons


def test_write_outputs_schema_and_audit(env):
    url = write_article(env, "2026-12-24", "c400", "2026-12-24 10:52:13",
                        exact_sentence("7765"))
    write_seeds(env, [url])
    result = sp.collect()
    sp.write_outputs(result)
    for path in (sp.QUOTES_PATH, sp.REFERENCES_PATH, sp.OIL_MILL_PATH):
        assert path.exists()
    with sp.QUOTES_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == ss.QUOTE_FIELDS
        rows = list(reader)
    assert len(rows) == 1 and rows[0]["symbol"] == "PK"
    audit = json.loads(sp.AUDIT_PATH.read_text(encoding="utf-8"))
    assert audit["quotes_rows"] == 1
    assert audit["checks"]["no_overlap_with_accepted_pk_rows"] is True
    assert (sp.PROJECT_ROOT / rows[0]["evidence"]).exists()
