"""Run the Phase 2 benchmark without network or trading credentials."""

import argparse
from dataclasses import replace
from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from alphaforge.config import PROCESSED_DATA_DIR, REPORTS_DIR, RAW_DATA_DIR, load_universe  # noqa: E402
from alphaforge.evaluator.benchmark import evaluate  # noqa: E402
from alphaforge.evaluator.demo import example_frames  # noqa: E402
from alphaforge.evaluator.market import load_market, prepare  # noqa: E402
from alphaforge.evaluator.report import write_report  # noqa: E402


def inventory_scenario(market, frame):
    """Use lagged inventory levels solely in the separate sensitivity scenario."""
    data = frame.loc[~frame.is_pre_listing_obs].copy()
    data["obs_date"] = pd.to_datetime(data.obs_date)
    data["effective_trade_date"] = pd.to_datetime(data.effective_trade_date)
    dates = market.close.index
    sessions = pd.Series(dates[1:], index=dates[:-1])
    universe = load_universe()
    if (
        data.empty
        or not data.obs_date.map(sessions).eq(data.effective_trade_date).all()
        or not data.is_official_receipt.eq(False).all()
        or not data.proxy_inventory_raw.between(0, float("inf"), inclusive="left").all()
        or not data.symbol.isin(
            [s for s in market.inventory if universe[s].exchange == "DCE"]
        ).all()
    ):
        raise ValueError("库存代理来源、日期或数据异常")
    proxy = data.pivot(index="effective_trade_date", columns="symbol", values="proxy_inventory_raw")
    inv = market.inventory.copy()
    if inv[proxy.columns].notna().any().any():
        raise ValueError("不得混用同一品种的官方仓单和库存代理")
    inv[proxy.columns] = proxy.reindex(dates).where(market.close[proxy.columns].notna())
    return replace(market, inventory=inv), sorted(proxy.columns)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--demo", action="store_true", help="合成数据冒烟，不用于验收")
    source.add_argument(
        "--data-dir", type=Path, default=PROCESSED_DATA_DIR, help="Phase 1 加工数据目录"
    )
    parser.add_argument("--output-dir", type=Path, default=REPORTS_DIR)
    scenario = parser.add_mutually_exclusive_group()
    scenario.add_argument(
        "--without-dce-2015", action="store_true", help="排除大商所 2015 年估算保证金和费用"
    )
    scenario.add_argument(
        "--inventory-sensitivity",
        action="store_true",
        help="单独评估滞后一个交易日的大商所库存代理",
    )
    args = parser.parse_args()
    if (args.inventory_sensitivity or args.without_dce_2015) and (
        args.demo or args.data_dir.resolve() != PROCESSED_DATA_DIR.resolve()
    ):
        parser.error("敏感性情景只适用于本地研究库")
    try:
        market = (
            prepare(*example_frames())
            if args.demo
            else load_market(args.data_dir, exclude_dce_2015=args.without_dce_2015)
        )
        partial = not args.demo and args.data_dir.resolve().name == "adapter_check"
        assumptions = None
        if not args.demo and not partial and (args.data_dir / "gap_execution.parquet").is_file():
            costs = pd.read_parquet(
                args.data_dir / "trading_costs.parquet",
                columns=["fee_estimated", "margin_estimated"],
                filters=[
                    ("trade_date", ">=", market.close.index.min()),
                    ("trade_date", "<=", market.close.index.max()),
                ],
            )
            assumptions = dict(
                estimated_rows=int((costs.fee_estimated & ~costs.margin_estimated).sum()),
                dce_rows=0 if args.without_dce_2015 else int(costs.margin_estimated.sum()),
                exclude_dce_2015=args.without_dce_2015,
                proxy_symbols=[],
            )
        if args.without_dce_2015:
            args.output_dir = args.output_dir / "without_dce_2015"
        if args.inventory_sensitivity:
            if not assumptions:
                parser.error("缺少缺报执行表，请先重建研究库")
            data = pd.read_parquet(
                RAW_DATA_DIR / "dce_receipt_proxy" / "dce_inventory_proxy_99qh_2015_2023.parquet"
            )
            market, assumptions["proxy_symbols"] = inventory_scenario(market, data)
            args.output_dir = args.output_dir / "inventory_sensitivity"
        result = evaluate(market)
        path = write_report(
            result,
            args.output_dir,
            demo=args.demo,
            check_symbols=list(market.close.columns) if partial else None,
            assumptions=assumptions,
        )
    except (OSError, ValueError, KeyError) as exc:
        parser.error(str(exc))
    print("合成数据，不用于业绩验收" if args.demo else "历史样本，需核实数据覆盖与费率")
    print(path)
    print(path.with_suffix(".json"))


if __name__ == "__main__":
    main()
