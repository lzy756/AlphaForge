"""Reusable wrapper to extend AP (pingguo7.cn) history without touching other sources.

This is the ``--ap-only`` path of ``spot8_agri.run_collection`` with a hard
network guard allowing only www.pingguo7.cn. Existing quotes.csv rows (including
all previously collected AP rows and any CJ/PK rows) are preserved unchanged.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import spot8_agri as m  # noqa: E402

ALLOWED_HOST = "www.pingguo7.cn"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Extend AP daily spot history from www.pingguo7.cn only (cached, resumable)"
    )
    parser.add_argument("--parse-only", action="store_true", help="Parse cached files only (no network)")
    parser.add_argument("--ap-min-date", default="2024-01-01", help="Stop once listing dates pass this date")
    parser.add_argument("--ap-max-pages", type=int, default=440, help="Maximum list-53 pages to scan")
    parser.add_argument("--delay", type=float, default=0.45, help="Per-host polite delay in seconds")
    args = parser.parse_args()

    orig_fetch = m.PoliteFetcher.fetch

    def guarded_fetch(self, url, cache_path, **kwargs):
        host = urllib.parse.urlparse(url).netloc
        if host != ALLOWED_HOST:
            return None, "host_not_permitted_ap_only"
        return orig_fetch(self, url, cache_path, **kwargs)

    m.PoliteFetcher.fetch = guarded_fetch
    try:
        audit = m.run_collection(
            parse_only=args.parse_only,
            ap_only=True,
            ap_min_date=args.ap_min_date,
            ap_max_pages=args.ap_max_pages,
            quhe_max_history_days=0,
            delay=args.delay,
        )
    finally:
        m.PoliteFetcher.fetch = orig_fetch

    summary = {
        "parse_only": audit["parse_only"],
        "ap_pages_scanned": audit["ap_pages_scanned"],
        "fetcher_stats": audit["fetcher_stats"],
        "blocked_hosts": audit["blocked_hosts"],
        "qixia_quotes": audit["quotes"]["AP"],
        "exclusions": audit["exclusions"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
