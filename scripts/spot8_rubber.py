#!/usr/bin/env python3
"""Collect new STR20 Qingdao bonded-warehouse spot observations for suffix rubber.

Reuses the strict Lunzhong/Mysteel parser from ``spot8_coastal.py``.  Only the
``青岛市场 STR20（泰国20号胶）库内现货`` RMB reference price (CNY/t), published
<= 18:00 Shanghai on the quote date, is eligible.  Dates already approved in
``data/raw/rolling/spot8/verified/accepted_rows.csv`` (symbol ``nr``) are
excluded so this suffix never overlaps prior canonical observations; rows
already accepted from this suffix's own cache are kept on rerun.  Existing
coastal and screened outputs are never modified.

Outputs live only under ``data/raw/rolling/spot8/rubber/``.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any

import pandas as pd
import requests

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.spot8_coastal import (  # noqa: E402
    QUOTE_COLUMNS,
    RAW_NR_COLUMNS,
    REFERENCE_COLUMNS,
    atomic_write_json,
    atomic_write_text,
    write_csv,
    rel_project,
    parse_nr_page,
    _raw_nr_rows,
)

SUFFIX = "rubber"
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / SUFFIX
CACHE_DIR = OUT_DIR / "cache"
EVIDENCE_DIR = OUT_DIR / "evidence"
SEED_FILES = [
    PROJECT_ROOT / "config" / "spot8_seeds" / "nr.txt",
    PROJECT_ROOT / "config" / "spot8_seeds" / "rubber.txt",
]
PRIOR_ACCEPTED = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "verified" / "accepted_rows.csv"
RETURNS_PATH = PROJECT_ROOT / "data" / "processed" / "rolling" / "real_returns.parquet"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
CUTOFF = dt.datetime.combine(dt.date(2000, 1, 1), dt.time(18, 0, 0)).time()


def load_seeds(paths: list[Path] | None = None) -> list[str]:
    urls: list[str] = []
    seen: set[str] = set()
    for path in paths or SEED_FILES:
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and line not in seen:
                seen.add(line)
                urls.append(line)
    return urls


def load_prior_dates(path: Path | None = None) -> set[str]:
    path = path or PRIOR_ACCEPTED
    if not path.exists():
        return set()
    own_prefix = rel_project(OUT_DIR).rstrip("/") + "/"
    with path.open(encoding="utf-8", newline="") as fh:
        dates: set[str] = set()
        for row in csv.DictReader(fh):
            evidence = (row.get("evidence") or "").replace("\\", "/")
            if evidence.startswith(own_prefix):
                continue
            if row.get("symbol") == "nr" and row.get("trade_date"):
                dates.add(row["trade_date"])
        return dates


def load_manifest_urls(path: Path = OUT_DIR / "manifest.csv") -> dict[str, str]:
    """Existing manifest mapping: seed index / URL -> cache_file.

    Numeric cache indexes are only trusted when the existing manifest row at
    that index names the same URL.  A reordered seed list therefore never
    reads or overwrites another URL's cached evidence.
    """
    by_url: dict[str, str] = {}
    by_index: dict[str, str] = {}
    if not path.exists():
        return {"by_url": by_url, "by_index": by_index}
    with path.open(encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            url = (row.get("url") or "").strip()
            cache_file = (row.get("cache_file") or "").strip()
            idx = (row.get("seed_index") or "").strip()
            if url and cache_file and url not in by_url:
                by_url[url] = cache_file
            if idx and url:
                by_index[idx] = url
    return {"by_url": by_url, "by_index": by_index}


def cache_path_for(
    idx: int,
    url: str,
    manifest_maps: dict[str, dict[str, str]],
    reserved: set[Path],
) -> Path:
    """Resolve the stable cache file for a seed URL without relabeling."""
    by_url = manifest_maps.get("by_url", {})
    by_index = manifest_maps.get("by_index", {})
    if url in by_url:
        return PROJECT_ROOT / by_url[url]
    default = CACHE_DIR / f"{SUFFIX}_{idx:03d}.html"
    if by_index.get(str(idx)) in (None, url) and default not in reserved:
        return default
    # Index already belongs to another URL (seed reorder): use a URL-derived
    # name so existing cache files and evidence never get overwritten.
    slug = hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]
    candidate = CACHE_DIR / f"{SUFFIX}_{idx:03d}_{slug}.html"
    while candidate in reserved:
        slug = hashlib.sha256((url + slug).encode("utf-8")).hexdigest()[:16]
        candidate = CACHE_DIR / f"{SUFFIX}_{idx:03d}_{slug}.html"
    return candidate


def load_trading_days(path: Path = RETURNS_PATH) -> set[str]:
    df = pd.read_parquet(path, columns=["symbol", "trade_date"])
    dates = pd.to_datetime(df.loc[df["symbol"] == "nr", "trade_date"])
    return {d.strftime("%Y-%m-%d") for d in dates}


def fetch_pages(
    urls: list[str],
    offline: bool = False,
    delay: float = 0.35,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept-Language": "zh-CN,zh;q=0.9"})
    manifest_maps = load_manifest_urls()
    reserved = {
        PROJECT_ROOT / p
        for p in manifest_maps.get("by_url", {}).values()
    }
    pages: list[dict[str, Any]] = []
    manifest: list[dict[str, Any]] = []
    for idx, url in enumerate(urls):
        cache_path = cache_path_for(idx, url, manifest_maps, reserved)
        reserved.add(cache_path)
        html_text = ""
        error = ""
        http_status: int | None = None
        fetched_at = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        from_cache = cache_path.exists()
        if from_cache:
            html_text = cache_path.read_text(encoding="utf-8")
        elif offline:
            error = "cache_missing_offline"
        else:
            try:
                resp = session.get(url, timeout=30)
                http_status = resp.status_code
                resp.encoding = "utf-8"
                if resp.status_code == 200 and "安全验证" not in resp.text[:2000]:
                    html_text = resp.text
                    atomic_write_text(cache_path, html_text)
                    from_cache = True
                elif resp.status_code == 200:
                    error = "anti_bot_interstitial"
                else:
                    error = f"http_{resp.status_code}"
            except Exception as exc:  # pragma: no cover - network variance
                error = f"request_error:{type(exc).__name__}:{exc}"
            time.sleep(delay)
        cache_rel = rel_project(cache_path) if cache_path.exists() and html_text else ""
        sha = hashlib.sha256(html_text.encode("utf-8")).hexdigest() if html_text else ""
        pages.append(
            {
                "seed_index": idx,
                "url": url,
                "cache_path": str(cache_path),
                "cache_rel": cache_rel,
                "html": html_text,
                "fetch_error": error,
                "http_status": http_status,
                "sha256": sha,
            }
        )
        manifest.append(
            {
                "seed_index": idx,
                "url": url,
                "cache_file": cache_rel,
                "http_status": http_status,
                "from_cache": from_cache,
                "bytes": len(html_text.encode("utf-8")) if html_text else 0,
                "sha256": sha,
                "fetched_at_utc": fetched_at,
                "fetch_error": error,
            }
        )
    return pages, manifest


def _reference(entry: dict[str, Any], status: str, reason: str) -> dict[str, Any]:
    target = entry.get("target_row") or {}
    raw = {
        "title": entry.get("title", ""),
        "published_at_precision": entry.get("publish_precision", ""),
        "publish_visible_text": entry.get("publish_visible_text", ""),
        "status_from_parser": entry.get("status", ""),
        "parser_reason": entry.get("reason", ""),
        "raw_usd_per_t": entry.get("raw_usd_per_t"),
        "prev_usd_per_t": entry.get("prev_usd_per_t"),
        "change_usd_per_t": entry.get("change_usd_per_t"),
        "fx_rate": entry.get("fx_rate"),
        "note": entry.get("note", ""),
        "warnings": entry.get("warnings", []),
        "target_cells": target,
    }
    return {
        "symbol": "nr",
        "trade_date": entry.get("trade_date", ""),
        "status": status,
        "reason": reason,
        "reference_price": entry.get("spot_price"),
        "unit": entry.get("unit", "CNY/t"),
        "published_at": entry.get("published_at", ""),
        "source": entry.get("source", ""),
        "url": entry.get("url", ""),
        "grade": entry.get("grade", ""),
        "location": entry.get("location", ""),
        "tax": entry.get("tax", ""),
        "evidence": entry.get("cache_file", ""),
        "raw_fields": json.dumps(raw, ensure_ascii=False),
    }


def evaluate_pages(
    pages: list[dict[str, Any]],
    prior_dates: set[str],
    trading_days: set[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    entries: list[dict[str, Any]] = []
    references: list[dict[str, Any]] = []
    for page in pages:
        if not page["html"]:
            references.append(
                {
                    "symbol": "nr",
                    "trade_date": "",
                    "status": "fetch_failed",
                    "reason": page["fetch_error"],
                    "reference_price": None,
                    "unit": "CNY/t",
                    "published_at": "",
                    "source": "",
                    "url": page["url"],
                    "grade": "",
                    "location": "",
                    "tax": "",
                    "evidence": "",
                    "raw_fields": "{}",
                }
            )
            continue
        entry = parse_nr_page(
            page["html"], page["url"], page["seed_index"], page["cache_rel"]
        )
        entry["symbol"] = "nr"
        entry["cache_file"] = page["cache_rel"]
        if entry["status"] != "ok" or entry.get("spot_price") is None:
            references.append(
                _reference(entry, entry.get("status", "parse_error"), entry.get("reason", ""))
            )
            continue
        trade_date = entry.get("trade_date", "")
        if trade_date in prior_dates:
            references.append(
                _reference(entry, "excluded_prior_approved_date", "trade_date already in previous accepted_rows.csv")
            )
            continue
        if trade_date not in trading_days:
            references.append(
                _reference(entry, "excluded_not_trading_day", "trade_date absent from nr real_returns calendar")
            )
            continue
        pub_dt: dt.datetime = entry["publish_dt"]
        if pub_dt.time() > CUTOFF:
            references.append(
                _reference(entry, "publish_after_1800", "published after 18:00 Shanghai; reference only")
            )
            continue
        grade = entry.get("grade", "")
        loc = entry.get("location", "")
        src = entry.get("source", "")
        if "STR20" not in grade or "泰国20号胶" not in grade or "库内现货" not in grade:
            references.append(_reference(entry, "grade_not_target", "not STR20 Thailand 20号胶 库内现货"))
            continue
        if "青岛" not in loc or "保税" not in loc:
            references.append(_reference(entry, "location_not_target", "not Qingdao bonded warehouse"))
            continue
        if "隆众" not in src:
            references.append(_reference(entry, "source_not_lunzhong", "source not Lunzhong/Mysteel"))
            continue
        if entry.get("unit") != "CNY/t":
            references.append(_reference(entry, "unit_not_cny_per_t", "unit is not CNY/t"))
            continue
        entries.append(entry)

    # Deduplicate per date: latest publication minute wins; conflicts -> refs only.
    by_date: dict[str, list[dict[str, Any]]] = {}
    for entry in entries:
        by_date.setdefault(entry["trade_date"], []).append(entry)
    accepted: list[dict[str, Any]] = []
    for trade_date, group in sorted(by_date.items()):
        for e in group:
            e["_minute"] = e["publish_dt"].strftime("%Y-%m-%d %H:%M")
        latest = max(e["_minute"] for e in group)
        latest_group = [e for e in group if e["_minute"] == latest]
        earlier = [e for e in group if e["_minute"] != latest]
        for e in earlier:
            references.append(
                _reference(e, "superseded_earlier_publication_reference_only", f"latest pre-18 publication is {latest}")
            )
        distinct = sorted({round(float(e["spot_price"]), 6) for e in latest_group})
        if len(distinct) > 1:
            for e in latest_group:
                references.append(
                    _reference(e, "conflicting_same_date_reference_only", f"conflicting prices {distinct}")
                )
            continue

        def key(e: dict[str, Any]) -> tuple[int, int, int]:
            url = str(e.get("url", ""))
            precision_rank = 0 if e.get("publish_precision") == "second" else 1
            desktop_rank = 0 if "nenghua.m.mysteel" not in url else 1
            return (precision_rank, desktop_rank, int(e.get("seed_index", 0)))

        latest_sorted = sorted(latest_group, key=key)
        chosen = latest_sorted[0]
        for e in latest_sorted[1:]:
            references.append(
                _reference(
                    e,
                    "duplicate_same_date_reference_only",
                    f"duplicate same-date quote at {latest} with identical price {chosen['spot_price']:g}; canonical kept",
                )
            )
        accepted.append(chosen)
    accepted.sort(key=lambda e: (e["trade_date"], e["url"]))
    references.sort(key=lambda r: (r["trade_date"], r["status"], r["url"]))
    return accepted, references, entries, []


def quote_row(entry: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": "nr",
        "trade_date": entry["trade_date"],
        "spot_price": f"{entry['spot_price']:.6g}",
        "unit": "CNY/t",
        "published_at": entry["published_at"],
        "source": entry["source"],
        "url": entry["url"],
        "grade": entry["grade"],
        "location": entry["location"],
        "tax": entry["tax"],
        "evidence": entry["cache_file"],
    }


def write_evidence(accepted: list[dict[str, Any]]) -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    for entry in accepted:
        payload = {
            "symbol": "nr",
            "trade_date": entry["trade_date"],
            "spot_price": entry["spot_price"],
            "unit": "CNY/t",
            "published_at": entry["published_at"],
            "published_at_precision": entry.get("publish_precision", ""),
            "source": entry["source"],
            "url": entry["url"],
            "grade": entry["grade"],
            "location": entry["location"],
            "tax": entry["tax"],
            "evidence_cache_file": entry.get("cache_file", ""),
            "title": entry.get("title", ""),
            "raw_usd_per_t": entry.get("raw_usd_per_t"),
            "prev_usd_per_t": entry.get("prev_usd_per_t"),
            "change_usd_per_t": entry.get("change_usd_per_t"),
            "fx_rate": entry.get("fx_rate"),
            "note": entry.get("note", ""),
            "warnings": entry.get("warnings", []),
            "target_row": entry.get("target_row"),
        }
        path = EVIDENCE_DIR / f"nr_{entry['trade_date']}.json"
        atomic_write_json(path, payload)
        entry["evidence_json"] = rel_project(path)


def build_dataset(
    offline: bool = False,
) -> dict[str, Any]:
    urls = load_seeds()
    prior_dates = load_prior_dates()
    trading_days = load_trading_days()
    pages, manifest = fetch_pages(urls, offline=offline)
    accepted, references, valid_entries, _ = evaluate_pages(pages, prior_dates, trading_days)
    write_evidence(accepted)
    write_csv(OUT_DIR / "quotes.csv", QUOTE_COLUMNS, [quote_row(e) for e in accepted])
    write_csv(OUT_DIR / "references.csv", REFERENCE_COLUMNS, references)
    write_csv(OUT_DIR / "raw_nr_table_rows.csv", RAW_NR_COLUMNS, _raw_nr_rows(valid_entries))
    write_csv(
        OUT_DIR / "manifest.csv",
        ["seed_index", "url", "cache_file", "http_status", "from_cache", "bytes", "sha256", "fetched_at_utc", "fetch_error"],
        manifest,
    )
    audit = {
        "suffix": SUFFIX,
        "symbol": "nr",
        "benchmark": "STR20（泰国20号胶）青岛保税区库内现货 人民币参考价 CNY/t",
        "seed_urls": len(urls),
        "prior_approved_nr_dates_excluded": len(prior_dates),
        "accepted": len(accepted),
        "dated_accepted": bool(accepted),
        "first_date": accepted[0]["trade_date"] if accepted else "",
        "last_date": accepted[-1]["trade_date"] if accepted else "",
        "reference_rows": len(references),
        "status_counts": {},
        "fetch_errors": sum(1 for m in manifest if m["fetch_error"]),
    }
    counts: dict[str, int] = {}
    for r in references:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    audit["status_counts"] = dict(sorted(counts.items()))
    atomic_write_json(OUT_DIR / "audit.json", audit)
    return audit


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="parse cached pages only")
    parser.add_argument("--parse-only", action="store_true", help="alias for --offline")
    args = parser.parse_args()
    audit = build_dataset(offline=args.offline or args.parse_only)
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
