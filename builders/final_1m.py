"""Final feature table builder - joins all streams into ML-ready table."""

from typing import Optional, List, Dict
import logging

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, FINAL_SCHEMA
from ..config import get_config
from ..utils.safe_math import clean_numeric

logger = logging.getLogger(__name__)


def build_final_table(
    klines_agg: pa.Table,
    trades_agg: Optional[pa.Table] = None,
    book_ticker_agg: Optional[pa.Table] = None,
    depth_agg: Optional[pa.Table] = None,
    oi_agg: Optional[pa.Table] = None,
    mark_funding_agg: Optional[pa.Table] = None,
    liquidations_agg: Optional[pa.Table] = None,
    symbol: str = "BTCUSDT",
) -> pa.Table:
    """Build final feature table by joining all aggregated streams.
    
    Base table is klines_1m, all other streams are left-joined.
    
    Args:
        klines_agg: Aggregated klines (required - base table)
        trades_agg: Aggregated trades
        book_ticker_agg: Aggregated book ticker
        depth_agg: Aggregated depth L20
        oi_agg: Aggregated open interest
        mark_funding_agg: Aggregated mark/funding
        liquidations_agg: Aggregated liquidations
        symbol: Trading symbol
        
    Returns:
        Final feature table
    """
    if klines_agg.num_rows == 0:
        logger.warning("No klines data - cannot build final table")
        return pa.table({}, schema=FINAL_SCHEMA)
    
    # Start with klines as base
    result = klines_agg
    
    # Track which streams are available
    has_trades = trades_agg is not None and trades_agg.num_rows > 0
    has_book_ticker = book_ticker_agg is not None and book_ticker_agg.num_rows > 0
    has_depth = depth_agg is not None and depth_agg.num_rows > 0
    has_oi = oi_agg is not None and oi_agg.num_rows > 0
    has_mark_funding = mark_funding_agg is not None and mark_funding_agg.num_rows > 0
    has_liquidations = liquidations_agg is not None and liquidations_agg.num_rows > 0
    
    # Join trades
    if has_trades:
        result = _left_join(result, trades_agg, ["symbol", "bucket_start_ms"])
    else:
        result = _add_empty_columns(result, [
            "trade_count_raw", "trade_qty_sum", "trade_notional_sum",
            "trade_vwap", "avg_trade_size", "max_trade_size",
            "buy_qty", "sell_qty", "trade_imbalance_qty"
        ])
    
    # Join book ticker
    if has_book_ticker:
        result = _left_join(result, book_ticker_agg, ["symbol", "bucket_start_ms"])
    else:
        result = _add_empty_columns(result, [
            "best_bid_last", "best_ask_last", "relative_spread_last",
            "spread_mean", "spread_max", "top_book_imbalance_last",
            "microprice_minus_mid"
        ])
    
    # Join depth
    if has_depth:
        result = _left_join(result, depth_agg, ["symbol", "bucket_start_ms"])
    else:
        result = _add_empty_columns(result, [
            "depth_mid_price", "depth_spread", "bid_depth_5", "ask_depth_5",
            "bid_depth_20", "ask_depth_20", "book_imbalance_5", "book_imbalance_20"
        ])
    
    # Join open interest
    if has_oi:
        result = _left_join(result, oi_agg, ["symbol", "bucket_start_ms"])
    else:
        result = _add_empty_columns(result, [
            "open_interest_last", "open_interest_change_1m", "open_interest_change_5m"
        ])
    
    # Join mark/funding
    if has_mark_funding:
        result = _left_join(result, mark_funding_agg, ["symbol", "bucket_start_ms"])
    else:
        result = _add_empty_columns(result, [
            "mark_price_last", "index_price_last", "funding_rate_last",
            "basis_mark_index", "minutes_to_funding"
        ])
    
    # Join liquidations
    if has_liquidations:
        result = _left_join(result, liquidations_agg, ["symbol", "bucket_start_ms"])
    else:
        result = _add_empty_columns(result, [
            "liquidation_count", "liquidation_qty_sum",
            "liquidation_notional_sum", "liquidation_imbalance"
        ])
    
    # Add quality flags
    result = _add_quality_flags(
        result,
        has_trades=has_trades,
        has_book_ticker=has_book_ticker,
        has_depth=has_depth,
        has_oi=has_oi,
        has_mark_funding=has_mark_funding,
        has_liquidations=has_liquidations,
    )
    
    # Add timeframe
    result = result.append_column(
        "timeframe",
        pa.array(["1m"] * result.num_rows)
    )
    
    # Ensure final schema
    result = result.select(FINAL_SCHEMA.names)
    
    return result


def _left_join(
    left: pa.Table,
    right: pa.Table,
    keys: List[str],
) -> pa.Table:
    """Perform left join on two tables.
    
    Args:
        left: Left table
        right: Right table
        keys: Join keys
        
    Returns:
        Joined table
    """
    if right.num_rows == 0:
        return left
    
    # Get common columns from right (excluding keys)
    right_cols = []
    right_names = set(right.schema.names)
    left_names = set(left.schema.names)
    
    for name in right.schema.names:
        if name not in keys:
            # Rename if column exists in both
            if name in left_names:
                # Skip duplicate columns for now
                continue
            right_cols.append(name)
    
    if not right_cols:
        return left
    
    # Create join keys
    left_keys = pa.table({k: left.column(k) for k in keys})
    right_keys = pa.table({k: right.column(k) for k in keys})
    
    # Perform hash join
    joined = pc.hash_join(
        left_keys,
        right_keys,
        "left",
        left,
        right.select(right_cols),
    )
    
    # Combine with left table
    result_cols = left.columns + [
        joined.column(c) for c in joined.schema.names
    ]
    
    return pa.table(result_cols)


def _add_empty_columns(
    table: pa.Table,
    column_names: List[str],
) -> pa.Table:
    """Add empty/null columns to table.
    
    Args:
        table: Input table
        column_names: Names of columns to add
        
    Returns:
        Table with added columns
    """
    new_cols = []
    for name in column_names:
        if name not in table.schema.names:
            new_cols.append(pa.array([None] * table.num_rows, type=pa.float64()))
    
    if new_cols:
        return pa.table(table.columns + new_cols)
    return table


def _add_quality_flags(
    table: pa.Table,
    has_trades: bool,
    has_book_ticker: bool,
    has_depth: bool,
    has_oi: bool,
    has_mark_funding: bool,
    has_liquidations: bool,
) -> pa.Table:
    """Add quality flag columns.
    
    Args:
        table: Input table
        has_trades: Whether trades data is available
        has_book_ticker: Whether book ticker data is available
        has_depth: Whether depth data is available
        has_oi: Whether open interest data is available
        has_mark_funding: Whether mark/funding data is available
        has_liquidations: Whether liquidations data is available
        
    Returns:
        Table with quality flags
    """
    n = table.num_rows
    
    new_cols = [
        pa.array([has_trades] * n, type=pa.bool_()),
        pa.array([has_book_ticker] * n, type=pa.bool_()),
        pa.array([has_depth] * n, type=pa.bool_()),
        pa.array([has_oi] * n, type=pa.bool_()),
        pa.array([has_mark_funding] * n, type=pa.bool_()),
        pa.array([has_liquidations] * n, type=pa.bool_()),
    ]
    
    return pa.table(
        table.columns + new_cols,
        schema=pa.schema(
            table.schema.names + [
                ("has_trades", pa.bool_()),
                ("has_book_ticker", pa.bool_()),
                ("has_depth", pa.bool_()),
                ("has_open_interest", pa.bool_()),
                ("has_mark_funding", pa.bool_()),
                ("has_liquidations", pa.bool_()),
            ]
        )
    )


def forward_fill(
    table: pa.Table,
    columns: List[str],
    max_minutes: int = 5,
    time_col: str = "bucket_start_ms",
) -> pa.Table:
    """Forward fill columns with time-based limit.
    
    Args:
        table: Input table
        columns: Columns to forward fill
        max_minutes: Maximum minutes to forward fill
        time_col: Time column name
        
    Returns:
        Table with forward-filled columns
    """
    if table.num_rows == 0:
        return table
    
    MINUTE_MS = 60_000
    max_diff_ms = max_minutes * MINUTE_MS
    
    result_cols = list(table.columns)
    
    for col_name in columns:
        if col_name not in table.schema.names:
            continue
        
        col = table.column(col_name)
        time_col_arr = table.column(time_col)
        
        # Forward fill with limit
        filled = _forward_fill_limited(col, time_col_arr, max_diff_ms)
        result_cols[table.schema.get_field_index(col_name)] = filled
    
    return pa.table(result_cols)


def _forward_fill_limited(
    values: pa.Array,
    times: pa.Array,
    max_diff_ms: int,
) -> pa.Array:
    """Forward fill with time-based limit.
    
    Args:
        values: Values to fill
        times: Timestamps
        max_diff_ms: Maximum difference in milliseconds
        
    Returns:
        Forward-filled array
    """
    # This is a simplified implementation
    # In production, you'd want to use a proper scan
    result = []
    last_valid = None
    last_time = None
    
    for i in range(values.length):
        val = values[i].as_py()
        t = times[i].as_py()
        
        if val is not None:
            last_valid = val
            last_time = t
            result.append(val)
        elif last_valid is not None and last_time is not None:
            # Check if within limit
            if t - last_time <= max_diff_ms:
                result.append(last_valid)
            else:
                result.append(None)
        else:
            result.append(None)
    
    return pa.array(result, type=pa.float64())