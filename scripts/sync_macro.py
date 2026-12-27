#!/usr/bin/env python3
"""AlphaForge Phase 3.0 daily macro-anchor synchronization CLI.

Fetches ChinaBond 1Y/10Y yields, SAFE USD/CNY parity, Sina DXY and Sina
CSI 300 / CSI 500 closes, aligns them to the research trading calendar and
upserts ``data/processed/alt/macro_anchors.parquet``::

    .\\.venv\\Scripts\\python.exe scripts\\sync_macro.py \
        --start-date 2015-01-01 --end-date 2023-12-31

After syncing it prints coverage dates, row count, per-column non-null rates
and the audit result of ``dxy_source_date < trade_date``.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Bootstrap: make ``import alphaforge`` work without editable install.
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from alphaforge.config import PROCESSED_DATA_DIR  # noqa: E402
from alphaforge.data.macro_loader import (  # noqa: E402
    MACRO_ANCHORS_SCHEMA,
    MacroAnchorLoader,
)


def _parse_date_arg(value: str, name: str = "date") -> date:
    text = str(value).strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise argparse.ArgumentTypeError(
        f"{name} 日期格式无效: {value!r}（应为 YYYY-MM-DD）"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sync_macro.py",
        description=(
            "同步日频金融宏观锚（中债国债收益率 / 外管局美元兑人民币中间价 / "
            "新浪 DXY / 沪深 300 / 中证 500）到 macro_anchors.parquet。"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--start-date",
        type=lambda value: _parse_date_arg(value, "--start-date"),
        default=date(2015, 1, 1),
        help="起始日期 YYYY-MM-DD（默认 2015-01-01）",
    )
    parser.add_argument(
        "--end-date",
        type=lambda value: _parse_date_arg(value, "--end-date"),
        default=date(2023, 12, 31),
        help="结束日期 YYYY-MM-DD（默认 2023-12-31）",
    )
    parser.add_argument(
        "--processed-dir",
        type=Path,
        default=None,
        help=f"加工数据目录（默认 {PROCESSED_DATA_DIR}）",
    )
    return parser


def _print_report(frame: pd.DataFrame, path: Path) -> bool:
    """Print coverage/column/leakage audit; return True if DXY lag is valid."""
    print("\n" + "=" * 78)
    print("宏观锚同步结果")
    print("=" * 78)
    print(f"  输出路径: {path}")
    if frame.empty:
        print("  覆盖日期: （空）")
        print("  行数: 0")
        print("  DXY 滞后核验: FAIL（有效匹配为 0 行）")
        return False

    trade_dates = pd.to_datetime(frame["trade_date"])
    print(
        f"  覆盖日期: {trade_dates.min().date().isoformat()} -> "
        f"{trade_dates.max().date().isoformat()}"
    )
    print(f"  行数: {len(frame)}")
    print("  各列非空率:")
    for column in MACRO_ANCHORS_SCHEMA:
        if column in frame.columns:
            rate = float(frame[column].notna().mean()) * 100.0
            print(f"    - {column}: {rate:.2f}%")
        else:
            print(f"    - {column}: 缺失列")

    if not {"dxy_source_date", "dxy_lag1"}.issubset(frame.columns):
        print("  DXY 滞后核验: FAIL（缺少 DXY 值或来源日期列）")
        return False
    source = pd.to_datetime(frame["dxy_source_date"])
    present = frame["dxy_lag1"].notna()
    valid = present & np.isfinite(frame["dxy_lag1"]) & (frame["dxy_lag1"] > 0)
    valid &= source < trade_dates
    total = int(valid.sum())
    if total == 0:
        print("  DXY 滞后核验: FAIL（有效匹配为 0 行）")
        return False
    violations = int(((present | source.notna()) & ~valid).sum())
    passed = violations == 0
    label = "PASS" if passed else "FAIL"
    print(
        f"  DXY 滞后核验 (dxy_source_date < trade_date): {label}"
        f"（有效匹配 {total}/{len(frame)}，违例 {violations}）"
    )
    return passed


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.start_date > args.end_date:
        parser.error(
            f"--start-date {args.start_date.isoformat()} 晚于 "
            f"--end-date {args.end_date.isoformat()}"
        )

    processed_dir = (
        Path(args.processed_dir)
        if args.processed_dir is not None
        else PROCESSED_DATA_DIR
    )
    print("=" * 78)
    print("AlphaForge Phase 3.0 日频金融宏观锚同步")
    print("=" * 78)
    print(f"  date range: {args.start_date.isoformat()} -> {args.end_date.isoformat()}")
    print(f"  processed_dir: {processed_dir}")
    print("=" * 78, flush=True)

    loader = MacroAnchorLoader(processed_dir=processed_dir)
    try:
        frame = loader.sync(
            start_date=args.start_date.isoformat(),
            end_date=args.end_date.isoformat(),
        )
    except (OSError, ValueError) as exc:
        print(f"  同步: FAIL（{exc}）")
        return 1
    if loader.errors:
        print(f"  同步: FAIL（{len(loader.errors)} 条错误）")
        for entry in loader.errors:
            print(f"    - [{entry.get('source')}] {entry.get('error')}")
        return 1
    ok = _print_report(frame, loader.macro_anchors_path)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
