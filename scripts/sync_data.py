#!/usr/bin/env python3
"""AlphaForge Phase 1 data synchronization and rebuild CLI.

Pipeline (in order):
    1. TqDataLoader      -- daily full-contract chain + 60m continuous bars + meta
    2. rebuild_all_dual_track -- dominant_map / signal_bars / real_returns
    3. AltDataLoader     -- local term structure + optional AkShare alt datasets
    4. generate_quality_report -- Markdown + JSON quality / 10w dynamic pool report

The script inserts ``PROJECT_ROOT/src`` into ``sys.path`` at startup, so it can
be run directly with the project venv without ``pip install -e .``::

    .\\.venv\\Scripts\\python.exe scripts\\sync_data.py --help
"""
from __future__ import annotations

import argparse
import re
import sys
import time
import traceback
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd

# ---------------------------------------------------------------------------
# Bootstrap: make ``import alphaforge`` work without editable install.
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from alphaforge.config import (  # noqa: E402
    PROCESSED_DATA_DIR,
    RAW_DATA_DIR,
    REPORTS_DIR,
    get_research_symbols,
    load_settings,
    load_universe,
)
from alphaforge.data import (  # noqa: E402
    AltDataLoader,
    TqDataLoader,
    generate_quality_report,
    normalize_symbol_code,
    rebuild_all_dual_track,
)

from alphaforge.data.schemas import write_parquet_atomic  # noqa: E402

_SHANGHAI_TZ = timezone(timedelta(hours=8))


# =============================================================================
# Argument parsing helpers
# =============================================================================

def _parse_date_arg(value: str, name: str = "date") -> date:
    """Parse a CLI date argument (``YYYY-MM-DD``, ``YYYY/MM/DD`` or ``YYYYMMDD``)."""
    text = str(value).strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise argparse.ArgumentTypeError(
        f"{name} 日期格式无效: {value!r}（应为 YYYY-MM-DD）"
    )


def _today_shanghai() -> date:
    return datetime.now(_SHANGHAI_TZ).date()


def _resolve_symbols(raw_symbols: str | None, universe: Mapping[str, Any]) -> list[str]:
    """Resolve comma/space separated symbols to canonical universe codes."""
    if raw_symbols is None or not str(raw_symbols).strip():
        return list(get_research_symbols(universe))

    resolved: list[str] = []
    seen: set[str] = set()
    for part in re.split(r"[,\s，]+", str(raw_symbols).strip()):
        if not part:
            continue
        canonical = normalize_symbol_code(part, universe)
        if not canonical:
            continue
        marker = canonical.casefold()
        if marker in seen:
            continue
        seen.add(marker)
        resolved.append(canonical)
    if not resolved:
        return list(get_research_symbols(universe))
    return resolved


def _read_calendar(path: Path) -> pd.DatetimeIndex:
    if path.suffix.lower() == ".parquet":
        frame = pd.read_parquet(path)
        for column in ("trade_date", "date"):
            if column in frame.columns:
                return _calendar_dates(frame[column])
        raise ValueError("交易日历 Parquet 需要 trade_date 或 date 列")
    frame = pd.read_csv(path, header=None, dtype=str)
    for column, heading in frame.iloc[0].items():
        if str(heading).strip().lower() in {"trade_date", "date"}:
            return _calendar_dates(frame[column].iloc[1:])
    return _calendar_dates(frame.iloc[:, 0])


def _calendar_dates(values: pd.Series) -> pd.DatetimeIndex:
    dates = pd.to_datetime(values.astype("string").str.strip(), format="mixed", errors="raise")
    calendar = pd.DatetimeIndex(dates).dropna().normalize().unique().sort_values()
    if calendar.empty:
        raise ValueError("交易日历无有效日期")
    return calendar


def _load_trading_calendar(
    calendar_file: Path | None, raw_dir: Path, end_date: date, allow_network: bool
) -> pd.DatetimeIndex | None:
    if calendar_file is not None:
        return _read_calendar(calendar_file)

    cache = raw_dir / "trading_calendar.parquet"
    calendar = None
    if cache.exists():
        try:
            calendar = _read_calendar(cache)
        except Exception as exc:
            print(f"交易日历缓存读取失败: {exc}", file=sys.stderr)

    if allow_network and (calendar is None or calendar[-1].date() <= end_date):
        try:
            import akshare as ak

            fetch_calendar = getattr(ak, "calendar_trade_date_hist_sina", None)
            if fetch_calendar is None:
                fetch_calendar = ak.tool_trade_date_hist_sina
            calendar = _calendar_dates(fetch_calendar()["trade_date"])
            write_parquet_atomic(
                pd.DataFrame({"trade_date": calendar}), cache,
                schema={"trade_date": "datetime64[ns]"},
            )
        except Exception as exc:
            print(f"AkShare 交易日历刷新失败: {exc}", file=sys.stderr)
    return calendar


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sync_data.py",
        description=(
            "AlphaForge Phase 1 数据同步与重建 CLI："
            "TqDataLoader -> rebuild_all_dual_track -> AltDataLoader -> "
            "generate_quality_report。"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例:\n"
            "  python scripts/sync_data.py --mode incremental\n"
            "  python scripts/sync_data.py --mode full --symbols rb,TA,sc --probe-historical\n"
            "  python scripts/sync_data.py --mode rebuild-only --skip-60m\n"
            "  python scripts/sync_data.py --report-only\n"
        ),
    )
    parser.add_argument(
        "--mode",
        choices=("full", "incremental", "rebuild-only"),
        default="incremental",
        help=(
            "同步模式：full=全量拉取；incremental=增量（默认）；"
            "rebuild-only=跳过 TqSdk 拉取，仅基于本地 raw 重建双轨与本地期限结构"
        ),
    )
    parser.add_argument(
        "--symbols",
        default=None,
        help="逗号分隔的品种代码；默认使用 universe.yaml 中全部研究池品种",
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
        default=None,
        help="结束日期 YYYY-MM-DD（默认今日，Asia/Shanghai）",
    )
    parser.add_argument(
        "--calendar-file", type=Path,
        help="交易日历文件（CSV、每行一个日期的文本或 Parquet）",
    )
    parser.add_argument(
        "--allow-quality-failure", action="store_true",
        help="允许质量检查未通过时返回成功退出码",
    )
    parser.add_argument(
        "--skip-tq",
        action="store_true",
        help="跳过 TqDataLoader 行情/元数据/60m 拉取阶段",
    )
    parser.add_argument(
        "--skip-alt",
        action="store_true",
        help="跳过整个 AltDataLoader 另类数据阶段",
    )
    parser.add_argument(
        "--skip-ak",
        action="store_true",
        help="不调用 AkShare：AltDataLoader 仅计算本地全合约链期限结构",
    )
    parser.add_argument(
        "--skip-60m",
        action="store_true",
        help="TqDataLoader 阶段跳过 60m 主力连续 K 线",
    )
    parser.add_argument(
        "--probe-historical",
        action="store_true",
        help="TqDataLoader 阶段探测更早的历史合约（默认关闭）",
    )
    parser.add_argument(
        "--report-only",
        action="store_true",
        help="仅生成数据质量与 10w 可执行池报告，不执行任何同步或重建",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help=f"原始数据目录（默认 {RAW_DATA_DIR}）",
    )
    parser.add_argument(
        "--processed-dir",
        type=Path,
        default=None,
        help=f"加工数据目录（默认 {PROCESSED_DATA_DIR}）",
    )
    parser.add_argument(
        "--reports-dir",
        type=Path,
        default=None,
        help=f"报告目录（默认 {REPORTS_DIR}）",
    )
    return parser


# =============================================================================
# Reporting helpers
# =============================================================================

def _fmt_seconds(seconds: float) -> str:
    if seconds < 1.0:
        return f"{seconds * 1000.0:.1f}ms"
    if seconds < 60.0:
        return f"{seconds:.2f}s"
    minutes, rem = divmod(seconds, 60.0)
    return f"{int(minutes)}m{rem:.1f}s"


def _print_items(title: str, items: Iterable[Any], limit: int = 50) -> None:
    values = [str(item) for item in items]
    if not values:
        return
    print(f"    {title}（{len(values)} 条）:")
    for item in values[:limit]:
        print(f"      - {item}")
    if len(values) > limit:
        print(f"      ... 其余 {len(values) - limit} 条已截断显示")


def _format_alt_error(entry: Any) -> str:
    if isinstance(entry, Mapping):
        source = entry.get("source", "alt")
        message = entry.get("error", entry)
        context_parts = [
            f"{key}={value}"
            for key, value in entry.items()
            if key not in {"source", "error"} and value is not None
        ]
        suffix = f" ({', '.join(context_parts)})" if context_parts else ""
        return f"[{source}] {message}{suffix}"
    return str(entry)


class StageLog:
    """Collects per-stage timing, row counts, warnings and errors."""

    def __init__(self) -> None:
        self.stages: list[dict[str, Any]] = []
        self.warnings: list[str] = []
        self.errors: list[str] = []

    def record(
        self,
        name: str,
        *,
        elapsed: float,
        skipped: bool = False,
        rows: int | None = None,
        warnings: Iterable[Any] = (),
        errors: Iterable[Any] = (),
        detail: str = "",
    ) -> None:
        warning_list = list(dict.fromkeys(str(item) for item in warnings if str(item)))
        error_list = list(dict.fromkeys(str(item) for item in errors if str(item)))
        self.stages.append(
            {
                "name": name,
                "elapsed": elapsed,
                "skipped": skipped,
                "rows": rows,
                "warnings": warning_list,
                "errors": error_list,
                "detail": detail,
            }
        )
        self.warnings.extend(warning_list)
        self.errors.extend(error_list)

        status = "跳过" if skipped else "完成"
        row_text = "-" if rows is None else f"{rows:,}"
        line = (
            f"[阶段] {name} {status} | 耗时 {_fmt_seconds(elapsed)} | "
            f"行数 {row_text}"
        )
        if detail:
            line += f" | {detail}"
        print(line, flush=True)
        _print_items("告警", warning_list)
        _print_items("错误", error_list)

    def print_summary(self) -> None:
        print("\n" + "=" * 78)
        print("阶段汇总")
        print("=" * 78)
        for item in self.stages:
            status = "跳过" if item["skipped"] else "完成"
            rows = "-" if item["rows"] is None else f"{item['rows']:,}"
            print(
                f"  - {item['name']}: {status}, 耗时 {_fmt_seconds(item['elapsed'])}, "
                f"行数 {rows}, 告警 {len(item['warnings'])}, 错误 {len(item['errors'])}"
            )
        print(f"  总告警: {len(set(self.warnings))} | 总错误: {len(set(self.errors))}")


# =============================================================================
# Pipeline stages
# =============================================================================

def _run_tq_stage(
    log: StageLog,
    *,
    raw_dir: Path,
    settings: Mapping[str, Any],
    universe: Mapping[str, Any],
    symbols: list[str],
    start_date: date,
    end_date: date | None,
    trading_calendar: pd.DatetimeIndex | None,
    incremental: bool,
    include_60m: bool,
    probe_historical: bool,
) -> None:
    stage_name = "1/4 TqDataLoader"
    started = time.perf_counter()
    loader: TqDataLoader | None = None
    warnings: list[Any] = []
    errors: list[Any] = []
    rows = 0
    detail = (
        f"incremental={incremental}, include_60m={include_60m}, "
        f"probe_historical={probe_historical}"
    )
    try:
        loader = TqDataLoader(
            raw_dir=raw_dir,
            settings=settings,
            universe=universe,
            trading_calendar=trading_calendar,
        )
        result = loader.sync_universe(
            symbols=symbols,
            start_date=start_date.isoformat(),
            end_date=end_date,
            incremental=incremental,
            include_60m=include_60m,
            probe_historical=probe_historical,
        )
        rows = int(result.get("rows", 0) or 0)
        warnings.extend(result.get("warnings", []) or [])
        errors.extend(result.get("errors", []) or [])
        detail = (
            f"成功 {result.get('succeeded', 0)}/{result.get('n_symbols', len(symbols))} 品种, "
            f"daily={int(result.get('daily_rows', 0) or 0):,}, "
            f"60m={int(result.get('rows_60m', 0) or 0):,}, "
            f"meta={int(result.get('meta_rows', 0) or 0):,}"
        )
    except Exception as exc:  # noqa: BLE001 - report and continue pipeline
        errors.append(f"{type(exc).__name__}: {exc}")
        print(traceback.format_exc(), file=sys.stderr)
    finally:
        if loader is not None:
            loader.close()
        # Ensure elapsed covers failed/successful runs alike.
        elapsed = time.perf_counter() - started
        log.record(
            stage_name,
            elapsed=elapsed,
            rows=rows,
            warnings=warnings,
            errors=errors,
            detail=detail,
        )


def _run_rebuild_stage(
    log: StageLog,
    *,
    raw_dir: Path,
    processed_dir: Path,
    settings: Mapping[str, Any],
    universe: Mapping[str, Any],
    symbols: list[str],
    end_date: date | None,
    trading_calendar: pd.DatetimeIndex | None,
) -> None:
    stage_name = "2/4 rebuild_all_dual_track"
    started = time.perf_counter()
    errors: list[Any] = []
    rows = 0
    detail = ""
    try:
        rebuilt = rebuild_all_dual_track(
            raw_dir=raw_dir,
            processed_dir=processed_dir,
            symbols=symbols,
            settings=settings,
            universe=universe,
            trading_calendar=trading_calendar,
            end_date=end_date,
        )
        counts = {
            "dominant_map": int(len(rebuilt.get("dominant_map", []))),
            "signal_bars": int(len(rebuilt.get("signal_bars", []))),
            "real_returns": int(len(rebuilt.get("real_returns", []))),
        }
        rows = sum(counts.values())
        detail = ", ".join(f"{name}={count:,}" for name, count in counts.items())
    except Exception as exc:  # noqa: BLE001
        errors.append(f"{type(exc).__name__}: {exc}")
        print(traceback.format_exc(), file=sys.stderr)
    elapsed = time.perf_counter() - started
    log.record(
        stage_name,
        elapsed=elapsed,
        rows=rows,
        errors=errors,
        detail=detail,
    )


def _run_alt_stage(
    log: StageLog,
    *,
    raw_dir: Path,
    processed_dir: Path,
    universe: Mapping[str, Any],
    symbols: list[str],
    start_date: date,
    end_date: date,
    include_ak: bool,
    incremental: bool,
) -> None:
    stage_name = "3/4 AltDataLoader"
    started = time.perf_counter()
    warnings: list[Any] = []
    errors: list[Any] = []
    rows = 0
    detail = f"include_ak={include_ak}"
    loader: AltDataLoader | None = None
    try:
        loader = AltDataLoader(
            processed_dir=processed_dir,
            universe=universe,
        )
        summary = loader.sync_all(
            raw_dir=raw_dir,
            symbols=symbols,
            start_date=start_date.isoformat(),
            end_date=end_date.isoformat(),
            include_ak=include_ak,
            incremental=incremental,
        )
        table_counts: dict[str, int] = {}
        for table_name in (
            "term_structure",
            "warehouse_receipts",
            "broker_positions",
            "spot_basis",
        ):
            frame = summary.get(table_name)
            count = int(len(frame)) if frame is not None else 0
            table_counts[table_name] = count
        rows = sum(table_counts.values())
        detail += ", " + ", ".join(
            f"{name}={count:,}" for name, count in table_counts.items()
        )
        raw_errors = summary.get("errors")
        if raw_errors is None and loader is not None:
            raw_errors = loader.errors
        for entry in raw_errors or []:
            errors.append(_format_alt_error(entry))
    except Exception as exc:  # noqa: BLE001
        errors.append(f"{type(exc).__name__}: {exc}")
        print(traceback.format_exc(), file=sys.stderr)
    elapsed = time.perf_counter() - started
    log.record(
        stage_name,
        elapsed=elapsed,
        rows=rows,
        warnings=warnings,
        errors=errors,
        detail=detail,
    )


def _print_pool_report(summary: Mapping[str, Any]) -> None:
    overview = summary.get("overview", {})
    if not isinstance(overview, Mapping):
        overview = {}
    dynamic_symbols = summary.get("exec_pool_100k_dynamic_symbols", []) or []
    if not isinstance(dynamic_symbols, list):
        dynamic_symbols = list(dynamic_symbols)

    print("\n" + "=" * 78)
    print("10w 动态可执行池结果")
    print("=" * 78)
    print(
        f"  动态可执行池品种数: "
        f"{overview.get('exec_pool_100k_dynamic_count', len(dynamic_symbols))}"
    )
    print(
        f"  动态可执行池品种: "
        f"{', '.join(str(s) for s in dynamic_symbols) if dynamic_symbols else '（无）'}"
    )
    print(
        f"  参考提示品种数: {overview.get('exec_pool_100k_hint_count', 0)} | "
        f"研究池总数: {overview.get('total_research_symbols', 0)} | "
        f"已覆盖: {overview.get('covered_symbols', 0)} | "
        f"覆盖率: {overview.get('coverage_ratio', 0)}"
    )
    checks = summary.get("checks", {}) or {}
    if isinstance(checks, Mapping):
        failed = [str(name) for name, passed in checks.items() if not passed]
        print(f"  自动检查: {len(checks) - len(failed)}/{len(checks)} 通过")
        if failed:
            print(f"  未通过检查项: {', '.join(failed)}")
    filtered = summary.get("per_symbol", [])
    if isinstance(filtered, list):
        rejected = [
            item
            for item in filtered
            if isinstance(item, Mapping) and not item.get("exec_pool_100k_dynamic")
        ]
        print(f"  被剔除品种数: {len(rejected)}")
        for item in rejected:
            symbol = item.get("symbol", "?")
            reasons = item.get("exec_100k_reject_reasons", []) or []
            reason_text = "；".join(str(reason) for reason in reasons)
            print(f"    - {symbol}: {reason_text or '-'}")


def _run_report_stage(
    log: StageLog,
    *,
    raw_dir: Path,
    processed_dir: Path,
    reports_dir: Path,
    settings: Mapping[str, Any],
    universe: Mapping[str, Any],
    symbols: list[str],
    allow_quality_failure: bool,
) -> None:
    stage_name = "4/4 generate_quality_report"
    started = time.perf_counter()
    errors: list[Any] = []
    warnings: list[Any] = []
    rows: int | None = None
    detail = ""
    summary: dict[str, Any] | None = None
    try:
        summary = generate_quality_report(
            raw_dir=raw_dir,
            processed_dir=processed_dir,
            reports_dir=reports_dir,
            settings=settings,
            universe=universe,
            symbols=symbols,
        )
        overview = summary.get("overview", {})
        warnings.extend(overview.get("warnings", []))
        if overview["all_checks_passed"] is False:
            message = "数据质量检查未通过，详见质量报告。"
            (warnings if allow_quality_failure else errors).append(message)
        detail = (
            f"markdown={reports_dir / 'data_quality_report.md'}, "
            f"json={reports_dir / 'data_quality_summary.json'}"
        )
    except Exception as exc:  # noqa: BLE001
        errors.append(f"{type(exc).__name__}: {exc}")
        print(traceback.format_exc(), file=sys.stderr)
    elapsed = time.perf_counter() - started
    log.record(
        stage_name,
        elapsed=elapsed,
        rows=rows,
        warnings=warnings,
        errors=errors,
        detail=detail,
    )
    if summary is not None:
        _print_pool_report(summary)


# =============================================================================
# Entry point
# =============================================================================

def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    start_date: date = args.start_date
    end_date: date = args.end_date or _today_shanghai()
    if start_date > end_date:
        parser.error(
            f"--start-date {start_date.isoformat()} 晚于 --end-date {end_date.isoformat()}"
        )

    raw_dir = Path(args.raw_dir) if args.raw_dir is not None else RAW_DATA_DIR
    processed_dir = (
        Path(args.processed_dir)
        if args.processed_dir is not None
        else PROCESSED_DATA_DIR
    )
    reports_dir = (
        Path(args.reports_dir) if args.reports_dir is not None else REPORTS_DIR
    )

    settings = load_settings()
    universe = load_universe()
    symbols = _resolve_symbols(args.symbols, universe)

    print("=" * 78)
    print("AlphaForge Phase 1 数据同步与重建")
    print("=" * 78)
    print(f"  mode: {args.mode}")
    print(f"  symbols ({len(symbols)}): {', '.join(symbols)}")
    print(f"  date range: {start_date.isoformat()} -> {end_date.isoformat()}")
    print(f"  raw_dir: {raw_dir}")
    print(f"  processed_dir: {processed_dir}")
    print(f"  reports_dir: {reports_dir}")
    print(
        f"  flags: skip_tq={args.skip_tq}, skip_alt={args.skip_alt}, "
        f"skip_ak={args.skip_ak}, skip_60m={args.skip_60m}, "
        f"probe_historical={args.probe_historical}, report_only={args.report_only}"
    )
    print("=" * 78, flush=True)

    log = StageLog()
    pipeline_started = time.perf_counter()

    if args.report_only:
        print("report-only 模式：跳过同步与重建，仅生成质量报告。", flush=True)
        for name in (
            "1/4 TqDataLoader",
            "2/4 rebuild_all_dual_track",
            "3/4 AltDataLoader",
        ):
            log.record(name, elapsed=0.0, skipped=True, rows=None, detail="report-only")
    else:
        online = args.mode != "rebuild-only" and (not args.skip_tq or not args.skip_alt)
        try:
            trading_calendar = _load_trading_calendar(
                args.calendar_file, raw_dir, end_date, online and not args.skip_ak
            )
        except (OSError, ValueError) as exc:
            parser.error(f"--calendar-file 无法读取: {exc}")

        # Stage 1: TqSdk market data + metadata + 60m bars.
        if args.mode == "rebuild-only":
            log.record(
                "1/4 TqDataLoader",
                elapsed=0.0,
                skipped=True,
                rows=None,
                detail="rebuild-only 模式跳过",
            )
        elif args.skip_tq:
            log.record(
                "1/4 TqDataLoader",
                elapsed=0.0,
                skipped=True,
                rows=None,
                detail="--skip-tq",
            )
        else:
            _run_tq_stage(
                log,
                raw_dir=raw_dir,
                settings=settings,
                universe=universe,
                symbols=symbols,
                start_date=start_date,
                end_date=args.end_date,
                trading_calendar=trading_calendar,
                incremental=(args.mode == "incremental"),
                include_60m=not args.skip_60m,
                probe_historical=args.probe_historical,
            )

        # Stage 2: dual-track dominant map / signal bars / real returns.
        _run_rebuild_stage(
            log,
            raw_dir=raw_dir,
            processed_dir=processed_dir,
            settings=settings,
            universe=universe,
            symbols=symbols,
            end_date=args.end_date,
            trading_calendar=trading_calendar,
        )

        # Stage 3: alternative data (local term structure + optional AkShare).
        if args.skip_alt:
            log.record(
                "3/4 AltDataLoader",
                elapsed=0.0,
                skipped=True,
                rows=None,
                detail="--skip-alt",
            )
        else:
            # rebuild-only never hits the network: local term structure only.
            include_ak = (not args.skip_ak) and (args.mode != "rebuild-only")
            _run_alt_stage(
                log,
                raw_dir=raw_dir,
                processed_dir=processed_dir,
                universe=universe,
                symbols=symbols,
                start_date=start_date,
                end_date=end_date,
                include_ak=include_ak,
                incremental=(args.mode == "incremental"),
            )

    # Stage 4: quality report + 10w dynamic executable pool.
    _run_report_stage(
        log,
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        reports_dir=reports_dir,
        settings=settings,
        universe=universe,
        symbols=symbols,
        allow_quality_failure=args.allow_quality_failure,
    )

    total_elapsed = time.perf_counter() - pipeline_started
    log.print_summary()
    print(f"总耗时: {_fmt_seconds(total_elapsed)}")

    unique_errors = list(dict.fromkeys(log.errors))
    if unique_errors:
        print(f"\n流水线共记录 {len(unique_errors)} 条错误，详见上方各阶段输出。")
        return 1
    print("\n流水线完成，无致命错误。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
