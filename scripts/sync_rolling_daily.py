"""Download full daily contract chains into an isolated Phase 3 staging area."""
import argparse
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from alphaforge.config import RAW_DATA_DIR, load_universe  # noqa: E402
from alphaforge.data.tq_loader import TqDataLoader, TqSdkClient  # noqa: E402

STAGE = RAW_DATA_DIR / "rolling"


class DailyBatch:
    """Cache independent Tq serials, leaving normalization to the Phase 1 loader."""

    def __init__(self, client, spec, start, end):
        self.frames, self.quotes = {}, {}
        self.ids = {True: [], False: []}
        api = client._ensure_api()

        async def fetch(symbol):
            bars = await api.get_kline_serial(symbol, 86400, data_length=1000)
            return bars.loc[bars.datetime > 0].copy()

        for expired in (False, True):
            ids = client.query_quotes(
                ins_class="FUTURE", exchange_id=spec.exchange,
                product_id=spec.code, expired=expired,
            )
            # DCE monthly-average futures share the product ID, but the
            # standard delivery key cannot represent their trailing F.
            if spec.exchange == "DCE":
                ids = [s for s in ids if not s.endswith("F")]
            for pos in range(0, len(ids), 24):
                quotes = client.get_quote_list(ids[pos:pos + 24])
                tasks = {
                    s: api.create_task(fetch(s)) for s, q in quotes.items()
                    if start.year <= q.delivery_year <= end.year + 3
                }
                deadline = time.time() + 60
                while not all(t.done() for t in tasks.values()):
                    if time.time() >= deadline:
                        raise TimeoutError(spec.code)
                    api.wait_update(deadline=min(deadline, time.time() + 0.3))
                for s, job in tasks.items():
                    frame = job.result()
                    if not frame.empty:
                        self.ids[expired].append(s)
                        self.frames[s] = frame
                        self.quotes[s] = quotes[s]

    def query_quotes(self, *, expired, **kwargs):
        return self.ids[expired]

    def get_quote_list(self, symbols):
        return {s: self.quotes[s] for s in symbols}

    def get_kline_serial(self, symbol, *args, **kwargs):
        return self.frames[symbol]


def sync(specs, names, end, baseline):
    failures = []
    with TqSdkClient() as client:
        for name in names:
            start = pd.Timestamp("2024-01-01" if name in baseline else "2016-01-04")
            if start > end:
                continue
            try:
                source = DailyBatch(client, specs[name], start, end)
                if not source.frames:
                    raise ValueError("no daily serials")
                folder = STAGE if name in baseline else STAGE / "expansion"
                loader = TqDataLoader(client=source, raw_dir=folder, universe=specs, max_retries=1)
                result = loader.sync_symbol_daily(name, start_date=start, end_date=end)
                data = pd.read_parquet(folder / "daily" / f"{name}.parquet")
                print(name, len(data), data.trade_date.min().date(), data.trade_date.max().date(),
                      "warnings", len(result["warnings"]), flush=True)
            except Exception as exc:
                failures.append(name)
                print(name, type(exc).__name__, flush=True)
    if failures:
        raise RuntimeError(f"Failed to stage {failures}")


if __name__ == "__main__":
    from alphaforge.config import get_baseline_symbols, get_research_symbols

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end", default=pd.Timestamp.now(tz="Asia/Shanghai").date().isoformat())
    parser.add_argument("symbols", nargs="*")
    args = parser.parse_args()
    sync(load_universe(), args.symbols or get_research_symbols(), pd.Timestamp(args.end),
         set(get_baseline_symbols()))
