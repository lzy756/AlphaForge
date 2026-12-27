"""Step H: extra PK Yinhe morning-report collection (suffix ``peanut``).

Offline by default.  Reads ``config/spot8_seeds/peanut.txt`` when present,
falling back to the cached raw copy and then ``logs/team-continuity/pkextra.txt``.
De-duplicates article IDs against prior seed configs, ``screened/pkmore.txt``
and ``verified/accepted_rows.csv``, and reuses the parsing helpers in
``scripts/spot8_screened.py``.

Only exact ``全国期货交割标准一级油料米均价`` articles published by 18:00 on a
real trading day are written to ``quotes.csv``.  Older pre-standard wording
``全国油厂一级油料米均价`` is kept only as a different-price reference in
``oil_mill_reference.csv`` (and in ``references.csv``), never in quotes.
Use ``--fetch`` to serially cache missing public 10jqka pages.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
import sys
import time
from decimal import Decimal
from pathlib import Path

import requests

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import spot8_screened as ss  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8"
OUT_DIR = RAW_ROOT / "peanut"
CACHE_DIR = OUT_DIR / "cache"
SEED_RAW = OUT_DIR / "pkextra.txt"
SEED_LOG = PROJECT_ROOT / "logs" / "team-continuity" / "pkextra.txt"
SEED_CONFIG_REL = Path("config") / "spot8_seeds" / "peanut.txt"
PRIOR_CONFIG_DIR = PROJECT_ROOT / "config" / "spot8_seeds"
PRIOR_PKMORE = RAW_ROOT / "screened" / "pkmore.txt"
ACCEPTED_ROWS = RAW_ROOT / "verified" / "accepted_rows.csv"
TRADE_DAYS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"

QUOTES_PATH = OUT_DIR / "quotes.csv"
REFERENCES_PATH = OUT_DIR / "references.csv"
OIL_MILL_PATH = OUT_DIR / "oil_mill_reference.csv"
METADATA_PATH = OUT_DIR / "raw_metadata.json"
AUDIT_PATH = OUT_DIR / "audit.json"

QUOTE_FIELDS = list(ss.QUOTE_FIELDS)
REFERENCE_FIELDS = list(ss.REFERENCE_FIELDS)

OLD_PHRASE = "全国油厂一级油料米均价"
OLD_SOURCE = "银河期货_全国油厂一级油料米_旧口径参考_非报价"
OLD_GRADE = "全国油厂一级油料米均价（旧口径，非期货交割标准一级，仅参考）"
OLD_REASON = (
    "older pre-standard wording 全国油厂一级油料米均价 only; "
    "different price reference, not 全国期货交割标准一级油料米均价"
)


def rel_path(path: Path | str) -> str:
    p = Path(path)
    try:
        return p.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except (ValueError, OSError):
        return p.as_posix()


def load_seed_urls(copy_to_raw: bool = True) -> list[str]:
    candidates = (PROJECT_ROOT / SEED_CONFIG_REL, SEED_RAW, SEED_LOG)
    source = next((path for path in candidates if path.exists()), None)
    if source is None:
        return []
    text = source.read_text(encoding="utf-8")
    if copy_to_raw and source != SEED_RAW:
        SEED_RAW.parent.mkdir(parents=True, exist_ok=True)
        if not SEED_RAW.exists() or SEED_RAW.read_text(encoding="utf-8") != text:
            SEED_RAW.write_text(text, encoding="utf-8")
    return [line.strip() for line in text.splitlines()
            if line.strip().startswith("http")]


def prior_seed_ids() -> dict[str, str]:
    """Article IDs already listed by earlier seed configs or pkmore.txt."""
    known: dict[str, str] = {}
    files = sorted(PRIOR_CONFIG_DIR.glob("*.txt")) + [PRIOR_PKMORE]
    for path in files:
        if not path.exists() or path.name.startswith("peanut"):
            continue
        for url in re.findall(r"https?://\S+", path.read_text(
                encoding="utf-8", errors="ignore")):
            known.setdefault(ss.pk_article_id(url), rel_path(path))
    return known


def load_accepted() -> tuple[dict[str, str], set[str], set[str]]:
    """Return accepted article IDs, accepted PK dates and all accepted dates."""
    rows = ss.load_csv(ACCEPTED_ROWS)
    ids: dict[str, str] = {}
    pk_dates: set[str] = set()
    all_dates: set[str] = set()
    for row in rows:
        date = (row.get("trade_date") or "").strip()
        if date:
            all_dates.add(date)
            if row.get("symbol") == "PK":
                pk_dates.add(date)
        url = row.get("url") or ""
        if url:
            ids[ss.pk_article_id(url)] = "url"
        evidence = row.get("evidence") or ""
        if evidence:
            stem = Path(evidence).stem
            if stem.startswith("c"):
                ids[stem] = "evidence"
    return ids, pk_dates, all_dates


def load_trade_days() -> set[str]:
    """Trading days from the local rolling returns calendar."""
    import pandas as pd
    df = pd.read_parquet(TRADE_DAYS_PATH, columns=["trade_date"])
    return set(pd.to_datetime(df["trade_date"]).dt.strftime("%Y-%m-%d"))


def canonical_url(html: str, fallback: str) -> str:
    match = re.search(
        r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\']([^"\']+)["\']',
        html, re.I,
    ) or re.search(
        r'<link[^>]+href=["\']([^"\']+)["\'][^>]+rel=["\']canonical["\']',
        html, re.I,
    )
    if match and "10jqka.com.cn" in match.group(1):
        return match.group(1)
    return fallback


def source_url(html: str, seed_url: str) -> str:
    """Mobile 10jqka pages are partial; use their full canonical desktop URL."""
    if "m.10jqka.com.cn" in seed_url:
        return canonical_url(html, seed_url)
    return seed_url


def minute_time(html: str) -> str:
    match = re.search(r"createTime\s*=\s*'(\d{4}-\d{2}-\d{2} \d{2}:\d{2})'", html)
    return match.group(1) if match else ""


def peanut_snippet(text: str) -> str:
    for phrase in ("油料米", "花生通货米", "花生"):
        sentence = ss.spot_sentence(text, phrase)
        if sentence:
            return sentence
    return ""


def _get(session: requests.Session, url: str, timeout: float):
    try:
        return session.get(url, timeout=timeout)
    except requests.RequestException:
        return None


def fetch_missing(urls: list[str], delay: float = 1.2,
                  timeout: float = 30.0) -> None:
    """Serially cache only missing public 10jqka pages in the owned folder."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update(ss.HEADERS)
    for url in urls:
        aid = ss.pk_article_id(url)
        target = CACHE_DIR / f"{aid}.html"
        status_path = CACHE_DIR / f"{aid}.status.json"
        if target.exists() and target.stat().st_size > 1000:
            continue
        attempts: list[dict] = []
        resp = _get(session, url, timeout)
        if resp is not None:
            attempts.append({"url": url, "status": resp.status_code,
                             "bytes": len(resp.content)})
        final_url = url
        status = resp.status_code if resp is not None else None
        if resp is not None and resp.status_code == 200:
            if not resp.encoding or resp.encoding.lower() == "iso-8859-1":
                resp.encoding = resp.apparent_encoding or "utf-8"
            html = resp.text
            canon = canonical_url(html, url)
            if "m.10jqka.com.cn" in url and canon != url:
                time.sleep(delay)
                resp2 = _get(session, canon, timeout)
                if resp2 is not None:
                    attempts.append({"url": canon, "status": resp2.status_code,
                                     "bytes": len(resp2.content)})
                    if resp2.status_code == 200:
                        if (not resp2.encoding
                                or resp2.encoding.lower() == "iso-8859-1"):
                            resp2.encoding = resp2.apparent_encoding or "utf-8"
                        html = resp2.text
                        final_url = canon
                        status = 200
            target.write_text(html, encoding="utf-8")
            if status_path.exists():
                status_path.unlink()
            print(f"[fetch] {status} {len(html)} chars {aid} {final_url}")
        else:
            status_path.write_text(json.dumps({
                "article_id": aid,
                "seed_url": url,
                "attempts": attempts,
                "fetched_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            print(f"[reject] {status} {aid} {url}")
        time.sleep(delay)


def old_reference(url: str, published_at: str, url_date: str, parsed: dict,
                  evidence: str) -> dict:
    trade_date = ss.date_of(published_at) if published_at else url_date
    sentence = parsed.get("other_sentence") or ""
    return {
        "symbol": "PK",
        "trade_date": trade_date,
        "spot_price": parsed.get("other_price", ""),
        "unit": "CNY/t",
        "published_at": published_at,
        "source": OLD_SOURCE,
        "url": url,
        "grade": OLD_GRADE,
        "location": "全国",
        "tax": "未注明",
        "evidence": evidence,
        "reason": OLD_REASON,
        "raw_text": sentence,
    }


def collect(fetch: bool = False) -> dict:
    urls = load_seed_urls(copy_to_raw=True)
    unique_urls: list[tuple[str, str]] = []
    seen: dict[str, str] = {}
    duplicate_urls: list[str] = []
    for url in urls:
        aid = ss.pk_article_id(url)
        if aid in seen:
            duplicate_urls.append(url)
            continue
        seen[aid] = url
        unique_urls.append((aid, url))

    prior = prior_seed_ids()
    accepted_ids, accepted_pk_dates, accepted_all_dates = load_accepted()

    to_process: list[tuple[str, str]] = []
    skipped_accepted: list[dict] = []
    skipped_prior: list[dict] = []
    for aid, url in unique_urls:
        if aid in accepted_ids:
            skipped_accepted.append({"article_id": aid, "url": url,
                                     "reason": "already in verified/accepted_rows.csv"})
            continue
        if aid in prior:
            skipped_prior.append({"article_id": aid, "url": url,
                                  "reason": f"prior seed duplicate ({prior[aid]})"})
            continue
        to_process.append((aid, url))

    if fetch:
        fetch_missing([url for _, url in to_process])

    if not TRADE_DAYS_PATH.exists() and not callable(load_trade_days):
        trade_days: set[str] = set()
    else:
        try:
            trade_days = load_trade_days()
        except Exception:  # pragma: no cover - only if calendar cache is absent
            trade_days = set()

    references: list[dict] = []
    old_references: list[dict] = []
    quotes: list[dict] = []
    quote_meta: list[dict] = []

    for aid, seed_url in to_process:
        cache_file = CACHE_DIR / f"{aid}.html"
        if not cache_file.exists() or cache_file.stat().st_size < 1:
            status_file = CACHE_DIR / f"{aid}.status.json"
            evidence = (rel_path(status_file) if status_file.exists()
                        else rel_path(cache_file))
            references.append(ss.ref_row(
                "PK", "", ss.PK_SOURCE, seed_url, ss.PK_GRADE, ss.PK_LOCATION,
                "未注明", evidence,
                "public 10jqka page unavailable in cache (HTTP 404 or not fetched)",
                "",
            ))
            continue
        html = cache_file.read_text(encoding="utf-8", errors="ignore")
        url = source_url(html, seed_url)
        parsed = ss.parse_pk_html(html, url)
        evidence = rel_path(cache_file)
        published_at = parsed["published_at"]
        url_date = parsed["url_date"]
        trade_date = ss.date_of(published_at) if published_at else url_date
        sentence = parsed["sentence"]
        fallback_text = (sentence or parsed["other_sentence"]
                         or peanut_snippet(parsed["text"]))

        old_added = False
        if parsed["other_price"]:
            old_row = old_reference(url, published_at, url_date, parsed, evidence)
            old_references.append(old_row)
            references.append(dict(old_row))
            old_added = True

        if not published_at or not ss.time_ok(published_at):
            if not old_added:
                references.append(ss.ref_row(
                    "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                    ss.PK_LOCATION, "未注明", evidence,
                    "published_at missing or after 18:00 cutoff",
                    fallback_text, published_at=published_at,
                ))
            continue
        if url_date and url_date != published_at[:10]:
            if not old_added:
                references.append(ss.ref_row(
                    "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                    ss.PK_LOCATION, "未注明", evidence,
                    f"article publication date {published_at[:10]} differs from "
                    f"URL date {url_date}", fallback_text,
                    published_at=published_at,
                ))
            continue
        if not parsed["has_huatai"]:
            if not old_added:
                references.append(ss.ref_row(
                    "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                    ss.PK_LOCATION, "未注明", evidence,
                    "article is not attributed to 银河期货", fallback_text,
                    published_at=published_at,
                ))
            continue
        if not parsed["has_exact"]:
            if not old_added:
                references.append(ss.ref_row(
                    "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                    ss.PK_LOCATION, "未注明", evidence,
                    "no exact 全国期货交割标准一级油料米均价 benchmark",
                    fallback_text, published_at=published_at,
                ))
            continue
        if ss.STALE_RE.search(sentence):
            references.append(ss.ref_row(
                "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                ss.PK_LOCATION, "未注明", evidence,
                "explicit stale spot wording: " + sentence, sentence,
                published_at=published_at,
            ))
            continue
        bounds = ss.parse_bounds(sentence, ss.PK_PHRASE, ss.PK_PRICE_RE,
                                 "元/吨", Decimal(1))
        if bounds is None:
            references.append(ss.ref_row(
                "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                ss.PK_LOCATION, "未注明", evidence,
                "no numerical exact-benchmark 全国期货交割标准一级油料米均价",
                sentence, published_at=published_at,
            ))
            continue
        if trade_date in accepted_pk_dates:
            references.append(ss.ref_row(
                "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                ss.PK_LOCATION, "未注明", evidence,
                "trade_date already present in verified/accepted_rows.csv for PK "
                "(no overlapping approved dates)",
                sentence, bounds["midpoint"], "CNY/t", published_at,
            ))
            continue
        if trade_days and trade_date not in trade_days:
            references.append(ss.ref_row(
                "PK", trade_date, ss.PK_SOURCE, url, ss.PK_GRADE,
                ss.PK_LOCATION, "未注明", evidence,
                "publication date is not a real_returns trading day",
                sentence, bounds["midpoint"], "CNY/t", published_at,
            ))
            continue

        out = {
            "symbol": "PK",
            "trade_date": trade_date,
            "spot_price": bounds["midpoint"],
            "unit": "CNY/t",
            "published_at": published_at,
            "source": ss.PK_SOURCE,
            "url": url,
            "grade": ss.PK_GRADE,
            "location": ss.PK_LOCATION,
            "tax": "未注明",
            "evidence": evidence,
        }
        quotes.append(out)
        quote_meta.append({
            **out,
            "origin": "10jqka_pk_yinhe_peanut",
            "article_id": aid,
            "seed_url": seed_url,
            "article_title": parsed["title"],
            "raw_text": sentence,
            "low": bounds["low"],
            "high": bounds["high"],
            "midpoint": bounds["midpoint"],
            "native_low": bounds["native_low"],
            "native_high": bounds["native_high"],
            "native_unit": bounds["native_unit"],
            "multiplier": bounds["multiplier"],
            "is_range": bounds["is_range"],
            "measurement_time_note": (
                "article publication time retained; spot observation time not stated; "
                "morning report treated as publication-date reported benchmark only"
            ),
            "proof": {
                "cached_html": evidence,
                "cached_html_sha256": ss.sha256_file(cache_file),
                "article_id": aid,
                "seed_list": rel_path(SEED_RAW),
            },
        })

    quotes.sort(key=lambda r: r["trade_date"])
    quotes = ss.dedup_quotes(quotes, references, {})
    meta_by_key = {(m["symbol"], m["trade_date"]): m for m in quote_meta}
    ordered_meta = [meta_by_key[(r["symbol"], r["trade_date"])] for r in quotes]
    old_references.sort(key=lambda r: (r["trade_date"], r["url"]))

    per_symbol = {
        "PK": {
            "quotes_rows": len(quotes),
            "min_trade_date": quotes[0]["trade_date"] if quotes else None,
            "max_trade_date": quotes[-1]["trade_date"] if quotes else None,
            "unique_trade_dates": len({r["trade_date"] for r in quotes}),
        }
    }
    audit = {
        "scope": ["PK"],
        "suffix": "peanut",
        "quotes_rows": len(quotes),
        "references_rows": len(references),
        "oil_mill_reference_rows": len(old_references),
        "per_symbol": per_symbol,
        "seeds": {
            "source_log": rel_path(SEED_LOG),
            "raw_copy": rel_path(SEED_RAW),
            "input_urls": len(urls),
            "unique_article_ids": len(unique_urls),
            "duplicate_urls": duplicate_urls,
            "skipped_accepted": skipped_accepted,
            "skipped_prior": skipped_prior,
            "processed_new": len(to_process),
        },
        "checks": {
            "only_pk": all(r["symbol"] == "PK" for r in quotes),
            "all_units_cny_t": all(r["unit"] == "CNY/t" for r in quotes),
            "all_pre_1800": all(ss.time_ok(r["published_at"]) for r in quotes),
            "all_trading_days": (
                all(r["trade_date"] in trade_days for r in quotes)
                if trade_days else None
            ),
            "no_overlap_with_accepted_pk_rows": not any(
                r["trade_date"] in accepted_pk_dates for r in quotes
            ),
            "no_old_price_in_quotes": all(
                OLD_PHRASE not in r.get("raw_text", "")
                for r in quote_meta
            ),
        },
    }
    metadata = {
        "benchmarks": {
            "PK": {
                "grade": ss.PK_GRADE,
                "location": ss.PK_LOCATION,
                "unit": "CNY/t",
                "tax": "未注明",
                "source": ss.PK_SOURCE,
                "note": (
                    "Exact 全国期货交割标准一级油料米均价 only, from public 10jqka "
                    "Yinhe morning-report pages; actual publication <=18:00 on a "
                    "real_returns trading day; no overlap with verified/accepted_rows.csv."
                ),
            },
            "PK_old_oil_mill_reference": {
                "grade": OLD_GRADE,
                "location": "全国",
                "unit": "CNY/t",
                "source": OLD_SOURCE,
                "note": (
                    "Older pre-standard 全国油厂一级油料米均价 wording saved separately "
                    "as a different price reference only; never included in quotes.csv."
                ),
            },
        },
        "sources": {
            "seed_list": rel_path(SEED_RAW),
            "seed_log": rel_path(SEED_LOG),
            "cache_dir": rel_path(CACHE_DIR),
            "accepted_rows": rel_path(ACCEPTED_ROWS),
            "prior_pkmore": rel_path(PRIOR_PKMORE),
            "trade_calendar": rel_path(TRADE_DAYS_PATH),
        },
        "quote_columns": QUOTE_FIELDS,
        "quotes": ordered_meta,
        "oil_mill_references": old_references,
        "references": references,
        "seeds": audit["seeds"],
    }
    return {
        "quotes": quotes,
        "references": references,
        "oil_mill_references": old_references,
        "metadata": metadata,
        "audit": audit,
    }


def write_outputs(result: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for path, rows, fields in (
        (QUOTES_PATH, result["quotes"], QUOTE_FIELDS),
        (REFERENCES_PATH, result["references"], REFERENCE_FIELDS),
        (OIL_MILL_PATH, result["oil_mill_references"], REFERENCE_FIELDS),
    ):
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields,
                                    extrasaction="ignore", lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    METADATA_PATH.write_text(
        json.dumps(result["metadata"], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    AUDIT_PATH.write_text(
        json.dumps(result["audit"], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build peanut-suffix PK benchmark CSV (offline by default)."
    )
    parser.add_argument("--fetch", action="store_true",
                        help="serially fetch missing public 10jqka seed pages")
    parser.add_argument("--no-write", action="store_true",
                        help="build and print summary without rewriting outputs")
    args = parser.parse_args(argv)
    result = collect(fetch=args.fetch)
    if not args.no_write:
        write_outputs(result)
    audit = result["audit"]
    p = audit["per_symbol"]["PK"]
    seeds = audit["seeds"]
    print(
        f"peanut quotes={audit['quotes_rows']} references={audit['references_rows']} "
        f"oil_mill_references={audit['oil_mill_reference_rows']} "
        f"PK={p['quotes_rows']}({p['min_trade_date']}..{p['max_trade_date']})"
    )
    print(
        f"seeds input={seeds['input_urls']} unique={seeds['unique_article_ids']} "
        f"dup_urls={len(seeds['duplicate_urls'])} "
        f"skipped_accepted={len(seeds['skipped_accepted'])} "
        f"skipped_prior={len(seeds['skipped_prior'])} "
        f"processed_new={seeds['processed_new']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
