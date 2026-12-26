"""Stage available historical Tq daily contracts. No current or continuous quotes."""

import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR, load_universe  # noqa: E402
from alphaforge.data.tq_loader import TqDataLoader, TqSdkClient  # noqa: E402

ROOT = RAW_DATA_DIR / "tq_research"
CUTOFF = pd.Timestamp("2024-01-01", tz="Asia/Shanghai").value


class Historical:
    """Inject only time-filtered serials into the Phase 1 loader."""

    def __init__(self, client, spec):
        self.frames = {}
        self.quotes = {}
        api = client._ensure_api()
        ids = client.query_quotes(
            ins_class="FUTURE", exchange_id=spec.exchange, product_id=spec.code, expired=True
        )

        async def collect(symbol):
            bars = await api.get_kline_serial(symbol, 86400, data_length=1000)
            stamp = bars["datetime"]
            return bars.loc[(stamp > 0) & (stamp < CUTOFF)].copy()

        for pos in range(0, len(ids), 24):
            quotes = client.get_quote_list(ids[pos : pos + 24])
            targets = {s: q for s, q in quotes.items() if 2015 <= q.delivery_year <= 2025}
            tasks = {s: api.create_task(collect(s)) for s in targets}
            deadline = time.time() + 45
            while not all(t.done() for t in tasks.values()):
                if time.time() >= deadline:
                    raise TimeoutError("Tq daily batch")
                api.wait_update(deadline=min(deadline, time.time() + 0.3))
            for s, t in tasks.items():
                frame = t.result()
                if not frame.empty:
                    self.frames[s] = frame
                    self.quotes[s] = targets[s]

    def query_quotes(self, *, expired, **kwargs):
        return list(self.frames) if expired else []

    def get_quote_list(self, symbols):
        return {s: self.quotes[s] for s in symbols}

    def get_kline_serial(self, symbol, *args, **kwargs):
        return self.frames[symbol]


def main():
    specs = load_universe()
    names = sys.argv[1:] or [name for name, s in specs.items() if s.research_pool]
    with TqSdkClient() as client:
        for name in names:
            if (ROOT / "daily" / f"{name}.parquet").exists():
                continue
            try:
                source = Historical(client, specs[name])
                info = TqDataLoader(
                    client=source, raw_dir=ROOT, universe=specs, max_retries=1
                ).sync_symbol_daily(name, start_date="2015-01-01", end_date="2023-12-31")
                print(
                    name, len(source.frames), info["daily_rows"], len(info["warnings"]), flush=True
                )
            except Exception as exc:
                print(
                    name,
                    type(exc).__name__,
                    str(exc)[:110]
                    if isinstance(exc, (AttributeError, KeyError, ValueError, TypeError))
                    else "",
                    flush=True,
                )
                if isinstance(exc, TimeoutError):
                    raise


if __name__ == "__main__":
    main()
