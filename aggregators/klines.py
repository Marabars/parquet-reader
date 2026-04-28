"""Klines (OHLCV) aggregator to 1-minute buckets."""

from typing import Optional

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, AGG_1M_SCHEMAS
from ..utils.time import calculate_bucket_start_ms, MINUTE_MS
from ..utils.safe_math import (
    safe_ratio,
    safe_log_return,
    safe_pct_change,
    clean_numeric,
)


def aggregate_klines_1m(
    table: pa.Table,
    symbol: str,
) -> pa.Table:
    """Aggregate klines to 1-minute buckets.
    
    Args:
        table: Input table with kline data
        symbol: Trading symbol
        
    Returns:
        Aggregated table with 1 row per minute
    """
    if table.num_rows == 0:
        return pa.table({}, schema=AGG_1M_SCHEMAS[StreamType.KLINES_1M])
    
    # Determine timestamp column
    ts_col = "open_time_ms" if "open_time_ms" in table.schema.names else "event_ts_ms"
    
    if ts_col not in table.schema.names:
        # Use first available timestamp
        for col in ["ts_exchange_ms", "ts_local_ms", "event_ts_ms"]:
            if col in table.schema.names:
                ts_col = col
                break
        else:
            raise ValueError("No timestamp column found in klines data")
    
    # Calculate bucket_start_ms
    ts_array = table.column(ts_col)
    bucket_start_ms = pc.floor_divide(ts_array, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Group by bucket and aggregate
    # For klines, we take the last record per minute (by close_time_ms or event_ts)
    
    # Sort by bucket_start_ms and then by close_time_ms (descending) to get last
    sorted_indices = pc.lexsort(
        [(-1 * (table.column("close_time_ms") if "close_time_ms" in table.schema.names else ts_array)),
         bucket_start_ms]
    )
    sorted_table = table.take(sorted_indices)
    
    # Re-compute bucket_start_ms after sort
    ts_array = sorted_table.column(ts_col)
    bucket_start_ms = pc.floor_divide(ts_array, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Group by bucket_start_ms and take first (which is now the last due to sort)
    keys = pa.table({
        "symbol": pa.array([symbol] * sorted_table.num_rows),
        "bucket_start_ms": bucket_start_ms,
    })
    
    # Aggregate functions
    agg_result = pc.groupby(
        sorted_table,
        keys,
        {
            "open": ["min"],
            "high": ["max"],
            "low": ["min"],
            "close": ["max"],
            "volume": ["sum"],
            "trade_count": ["sum"],
            "taker_buy_base_vol": ["sum"],
            "quote_volume": ["sum"],
        }
    )
    
    # Flatten aggregated columns
    symbol_arr = agg_result.column("symbol")
    bucket_arr = agg_result.column("bucket_start_ms")
    
    open_arr = agg_result.column("open_min").flatten()
    high_arr = agg_result.column("high_max").flatten()
    low_arr = agg_result.column("low_min").flatten()
    close_arr = agg_result.column("close_max").flatten()
    volume_arr = agg_result.column("volume_sum").flatten()
    trade_count_arr = agg_result.column("trade_count_sum").flatten()
    taker_buy_arr = agg_result.column("taker_buy_base_vol_sum").flatten()
    quote_vol_arr = agg_result.column("quote_volume_sum").flatten()
    
    # Calculate derived features
    taker_buy_ratio = safe_ratio(taker_buy_arr, volume_arr)
    
    # Calculate returns using shift
    # Sort by bucket_start_ms
    sorted_indices = pc.lexsort([bucket_arr])
    close_sorted = close_arr.take(sorted_indices)
    bucket_sorted = bucket_arr.take(sorted_indices)
    
    # Shift close by 1 to get previous close
    prev_close = pc.shift(close_sorted, 1)
    prev_close = pc.if_else(pc.equal(bucket_sorted, pc.shift(bucket_sorted, 1)), prev_close, pa.null(pa.float64()))
    
    # Return 1m
    return_1m = safe_pct_change(close_arr, prev_close)
    
    # Log return
    log_return_1m = safe_log_return(close_arr, prev_close)
    
    # Candle range percentage
    candle_range_pct = pc.divide(pc.subtract(high_arr, low_arr), open_arr)
    
    # Body percentage
    body_pct = pc.divide(pc.subtract(close_arr, open_arr), open_arr)
    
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
        "open": open_arr,
        "high": high_arr,
        "low": low_arr,
        "close": close_arr,
        "volume": volume_arr,
        "trade_count": trade_count_arr,
        "taker_buy_ratio": clean_numeric(taker_buy_ratio),
        "return_1m": clean_numeric(return_1m),
        "log_return_1m": clean_numeric(log_return_1m),
        "candle_range_pct": clean_numeric(candle_range_pct),
        "body_pct": clean_numeric(body_pct),
        "raw_rows_count": pa.array([table.num_rows] * agg_result.num_rows, type=pa.int64()),
    })
    
    # Ensure schema
    result = result.select(AGG_1M_SCHEMAS[StreamType.KLINES_1M].names)
    
    return result