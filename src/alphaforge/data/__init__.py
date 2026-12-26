"""Layer 1: China commodity futures data lake, dual-track rollover & fundamental/term-structure loaders.

Unified public API for the Phase 1 data layer. Importing this package does
not import ``tqsdk`` or ``akshare``; those dependencies are loaded lazily by
the concrete loader implementations only when real network access is used.
"""
from __future__ import annotations

from .alt_loader import AltDataLoader, compute_term_structure_from_chain
from .quality import (
    evaluate_data_quality,
    generate_quality_report,
    render_quality_markdown,
)
from .rollover import (
    build_dominant_map,
    build_dual_track_for_symbol,
    build_real_returns,
    build_signal_bars,
    rebuild_all_dual_track,
    reconstruct_as_of_signal_bars,
)
from .schemas import (
    BROKER_POSITIONS_PK,
    BROKER_POSITIONS_SCHEMA,
    CONTRACT_META_PK,
    CONTRACT_META_SCHEMA,
    DOMINANT_MAP_PK,
    DOMINANT_MAP_SCHEMA,
    RAW_60M_PK,
    RAW_60M_SCHEMA,
    RAW_DAILY_PK,
    RAW_DAILY_SCHEMA,
    REAL_RETURNS_PK,
    REAL_RETURNS_SCHEMA,
    SIGNAL_BARS_PK,
    SIGNAL_BARS_SCHEMA,
    SPOT_BASIS_PK,
    SPOT_BASIS_SCHEMA,
    TERM_STRUCTURE_PK,
    TERM_STRUCTURE_SCHEMA,
    WAREHOUSE_RECEIPTS_PK,
    WAREHOUSE_RECEIPTS_SCHEMA,
    PKCols,
    Schema,
    build_tq_contract_id,
    compute_exit_cutoff_date,
    delivery_month_start,
    empty_dataframe,
    enforce_schema,
    infer_futures_trade_date,
    make_contract_key,
    next_scheduled_trading_date,
    normalize_symbol_code,
    parse_contract_delivery,
    read_parquet_or_empty,
    upsert_parquet,
    utc_ns_to_shanghai_date,
    utc_ns_to_shanghai_ts,
    validate_phase1_settings,
    write_parquet_atomic,
)
from .tq_loader import (
    TqClientProtocol,
    TqDataLoader,
    TqSdkClient,
    verify_contract_meta,
)

__all__ = [
    # schemas: schema contracts and primary keys
    "Schema",
    "PKCols",
    "CONTRACT_META_SCHEMA",
    "CONTRACT_META_PK",
    "RAW_DAILY_SCHEMA",
    "RAW_DAILY_PK",
    "RAW_60M_SCHEMA",
    "RAW_60M_PK",
    "DOMINANT_MAP_SCHEMA",
    "DOMINANT_MAP_PK",
    "SIGNAL_BARS_SCHEMA",
    "SIGNAL_BARS_PK",
    "REAL_RETURNS_SCHEMA",
    "REAL_RETURNS_PK",
    "TERM_STRUCTURE_SCHEMA",
    "TERM_STRUCTURE_PK",
    "WAREHOUSE_RECEIPTS_SCHEMA",
    "WAREHOUSE_RECEIPTS_PK",
    "BROKER_POSITIONS_SCHEMA",
    "BROKER_POSITIONS_PK",
    "SPOT_BASIS_SCHEMA",
    "SPOT_BASIS_PK",
    # schemas: identity, time, settings, IO helpers
    "empty_dataframe",
    "enforce_schema",
    "make_contract_key",
    "delivery_month_start",
    "compute_exit_cutoff_date",
    "parse_contract_delivery",
    "build_tq_contract_id",
    "normalize_symbol_code",
    "utc_ns_to_shanghai_ts",
    "utc_ns_to_shanghai_date",
    "next_scheduled_trading_date",
    "infer_futures_trade_date",
    "validate_phase1_settings",
    "write_parquet_atomic",
    "read_parquet_or_empty",
    "upsert_parquet",
    # tq_loader
    "TqClientProtocol",
    "TqSdkClient",
    "TqDataLoader",
    "verify_contract_meta",
    # rollover
    "build_dominant_map",
    "build_signal_bars",
    "reconstruct_as_of_signal_bars",
    "build_real_returns",
    "build_dual_track_for_symbol",
    "rebuild_all_dual_track",
    # alt_loader
    "AltDataLoader",
    "compute_term_structure_from_chain",
    # quality
    "evaluate_data_quality",
    "render_quality_markdown",
    "generate_quality_report",
]
