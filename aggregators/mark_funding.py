"""Mark price / funding aggregator to 1-minute buckets."""

from typing import Optional

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, AGG_1M_SCHEMAS
from ..utils.time import MINUTE_MS
from ..utils.safe_math import (
    safe_ratio,
    clean_numeric,
)


def aggregate_mark_funding_1m(
    table: pa.Table,
    symbol: str,
    close_price: Optional[pa.Array] = None,
) -> pa.Table:
    """Aggregate mark/funding data to 1-minute buckets.
    
    Args:
        table: Input table with mark/funding data
        symbol: Trading symbol
        close_price: Optional close price from klines for basis calculation
        
    Returns:
        Aggregated table with 1 row per minute
    """
    if table.num_rows == 0:
        return pa.table({}, schema=AGG_1M_SCHEMAS[StreamType.MARK_FUNDING])
    
    # Determine timestamp column
    ts_col = "event_ts_ms"
    if ts_col not in table.schema.names:
        for col in ["ts_exchange_ms", "ts_local_ms"]:
            if col in table.schema.names:
                ts_col = col
                break
        else:
            raise ValueError("No timestamp column found in mark/funding data")
    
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
    
    # Take last values per minute
    agg_result = pc.groupby(
        sorted_table,
        keys,
        {
            "mark_price": ["last"],
            "index_price": ["last"],
            "funding_rate": ["last"],
            "next_funding_time_ms": ["last"],
        }
    )
    
    # Build result
    symbol_arr = agg_result.column("symbol")
    bucket_arr = agg_result.column("bucket_start_ms")
    
    mark_price = agg_result.column("mark_price_last").flatten()
    index_price = agg_result.column("index_price_last").flatten()
    funding_rate = agg_result.column("funding_rate_last").flatten()
    next_funding = agg_result.column("next_funding_time_ms_last").flatten()
    
    # Basis: mark - index
    basis_mark_index = pc.subtract(
        safe_ratio(mark_price, index_price),
        pa.scalar(1.0)
    )
    
    # Mark close basis (if close price provided)
    mark_close_basis = None
    if close_price is not None:
        mark_close_basis = pc.subtract(
            safe_ratio(mark_price, close_price),
            pa.scalar(1.0)
        )
    
    # Minutes to funding
    minutes_to_funding = pc.divide(
        pc.subtract(next_funding, bucket_arr),
        pa.scalar(float(MINUTE_MS))
    )
    
    # Convert bucket_start_ms to datetime
    bucket_start_dt = pc.to_timestamp(bucket_arr, "ms")
    
    # Format date
    date_str = pc.strftime(bucket_start_dt, "%Y-%m-%d")
    
    # Build result table
    result_dict = {
        "symbol": symbol_arr,
        "bucket_start_ms": bucket_arr,
        "bucket_start_dt": bucket_start_dt,
        "date": date_str,
        "mark_price_last": mark_price,
        "index_price_last": index_price,
        "funding_rate_last": funding_rate,
        "basis_mark_index": clean_numeric(basis_mark_index),
        "minutes_to_funding": clean_numeric(minutes_to_funding),
        "raw_rows_count": pa.array([table.num_rows] * agg_result.num_rows, type=pa.int64()),
    }
    
    if mark_close_basis is not None:
        result_dict["mark_close_basis"] = clean_numeric(mark_close_basis)
    else:
        result_dict["mark_close_basis"] = pa.array([None] * agg_result.num_rows, type=pa.float64())
    
    result = pa.table(result_dict)
    
    # Ensure schema
    result = result.select(AGG_1M_SCHEMAS[StreamType.MARK_FUNDING].names)
    
    return result