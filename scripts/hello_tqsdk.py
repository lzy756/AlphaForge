"""Quick connectivity check for TqSdk using credentials from .env."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv
from tqsdk import TqApi, TqAuth

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def main() -> None:
    user = os.environ.get("TQ_USER", "").strip()
    password = os.environ.get("TQ_PASSWORD", "").strip()
    if not user or not password:
        raise RuntimeError("Missing TQ_USER or TQ_PASSWORD in F:\\AlphaForge\\.env")

    api = TqApi(auth=TqAuth(user, password))
    try:
        quote = api.get_quote("SHFE.rb2701")
        print(
            f"Connected! {quote.instrument_id} | last={quote.last_price} "
            f"| mult={quote.volume_multiple} | tick={quote.price_tick} "
            f"| oi={quote.open_interest}"
        )
    finally:
        api.close()


if __name__ == "__main__":
    main()
