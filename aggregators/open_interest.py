"""Open interest aggregator to 1-minute buckets."""

from typing import Optional

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, AGG_1M_SCHEMAS
from ..utils.time import MINUTE_MS
from ..utils.safe_math import (
    safe_pct_change,
    clean_numeric,
)


def aggregate_open_interest_1m(
    table: pa.Table,
    symbol: str,
) -> pa.Table:
    """Aggregate open interest to 1-minute buckets.
    
    Args:
        table: Input table with open interest data
        symbol: Trading symbol
        
    Returns:
        Aggregated table with 1 row per minute
    """
    if table.num_rows == 0:
        return pa.table({}, schema=AGG_1M_SCHEMAS[StreamType.OPEN_INTEREST])
    
    # Determine timestamp column
    ts_col = "event_ts_ms"
    if ts_col not in table.schema.names:
        for col in ["ts_exchange_ms", "ts_local_ms"]:
            if col in table.schema.names:
                ts_col = col
                break
        else:
            raise ValueError("No timestamp column found in open interest data")
    
    # Calculate bucket_start_ms
    ts_array = table.column(ts_col)
    bucket_start_ms = pc.floor_divide(ts_array, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Sort by bucket_start_ms and timestamp (descending) to get last value
    sorted_indices = pc.lexsort([(-1 * ts_array), bucket_start_ms])
    sorted_table = table.take(sorted_indices)
    
    # Re-compute bucket_start_ms after sort
    ts_array = sorted_table.column(ts_col)
    bucket_start_ms = pc.floor_divide(ts_array, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Group by bucket_start_ms and take first (last by timestamp)
    keys = pa.table({
        "symbol": pa.array([symbol] * sorted_table.num_rows),
        "bucket_start_ms": bucket_start_ms,
    })
    
    # Take last open interest value per minute
    agg_result = pc.groupby(
        sorted_table,
        keys,
        {
            "open_interest": ["last"],
        }
    )
    
    # Build result
    symbol_arr = agg_result.column("symbol")
    bucket_arr = agg_result.column("bucket_start_ms")
    
    oi_last = agg_result.column("open_interest_last").flatten()
    
    # Sort by bucket to calculate changes
    sorted_indices = pc.lexsort([bucket_arr])
    oi_sorted = oi_last.take(sorted_indices)
    bucket_sorted = bucket_arr.take(sorted_indices)
    
    # Previous OI (shift by 1)
    prev_oi = pc.shift(oi_sorted, 1)
    # Only valid if bucket is consecutive
    prev_oi = pc.if_else(
        pc.equal(bucket_sorted, pc.shift(bucket_sorted, 1)),
        prev_oi,
        pa.null(pa.float64())
    )
    
    # Change 1m
    oi_change_1m = pc.subtract(oi_last, prev_oi)
    oi_return_1m = safe_pct_change(oi_last, prev_oi)
    
    # Change 5m and 15m (rolling diff)
    prev_oi_5m = pc.shift(oi_sorted, 5)
    prev_oi_5m = pc.if_else(
        pc.equal(bucket_sorted, pc.shift(bucket_sorted, 5)),
        prev_oi_5m,
        pa.null(pa.float64())
    )
    oi_change_5m = pc.subtract(oi_last, prev_oi_5m)
    
    prev_oi_15m = pc.shift(oi_sorted, 15)
    prev_oi_15m = pc.if_else(
        pc.equal(bucket_sorted, pc.shift(bucket_sorted, 15)),
        prev_oi_15m,
        pa.null(pa.float64())
    )
    oi_change_15m = pc.subtract(oi_last, prev_oi_15m)
    
    # Convert bucket_start_ms to datetime
    bucket_start_dt = pc.to_timestamp(bucket_arr, "ms")
    
    # Format date
    date_str = pc.strftime(bucket_start_dt, "%Y-%m-%d")
    
    # Build result table
    result = pa.table({
        "symbol": symbol_arr,
        "bucket_start_ms": bucket_arr,
        "bucket_start_dt": bucket_start_dt,
        "date": date_str,
        "open_interest_last": oi_last,
        "open_interest_change_1m": clean_numeric(oi_change_1m),
        "open_interest_return_1m": clean_numeric(oi_return_1m),
        "open_interest_change_5m": clean_numeric(oi_change_5m),
        "open_interest_change_15m": clean_numeric(oi_change_15m),
        "raw_rows_count": pa.array([table.num_rows] * agg_result.num_rows, type=pa.int64()),
    })
    
    # Ensure schema
    result = result.select(AGG_1M_SCHEMAS[StreamType.OPEN_INTEREST].names)
    
    return result