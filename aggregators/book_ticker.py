"""Book ticker aggregator to 1-minute buckets."""

from typing import Optional

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, AGG_1M_SCHEMAS
from ..utils.time import MINUTE_MS
from ..utils.safe_math import (
    safe_spread,
    safe_relative_spread,
    safe_mid_price,
    safe_microprice,
    safe_imbalance,
    clean_numeric,
)


def aggregate_book_ticker_1m(
    table: pa.Table,
    symbol: str,
) -> pa.Table:
    """Aggregate book ticker to 1-minute buckets.
    
    Args:
        table: Input table with book ticker data
        symbol: Trading symbol
        
    Returns:
        Aggregated table with 1 row per minute
    """
    if table.num_rows == 0:
        return pa.table({}, schema=AGG_1M_SCHEMAS[StreamType.BOOK_TICKER])
    
    # Determine timestamp column
    ts_col = "event_ts_ms"
    if ts_col not in table.schema.names:
        for col in ["ts_exchange_ms", "ts_local_ms"]:
            if col in table.schema.names:
                ts_col = col
                break
        else:
            raise ValueError("No timestamp column found in book ticker data")
    
    # Calculate bucket_start_ms
    ts_array = table.column(ts_col)
    bucket_start_ms = pc.floor_divide(ts_array, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Get columns
    bid_p = table.column("bid_p")
    bid_q = table.column("bid_q")
    ask_p = table.column("ask_p")
    ask_q = table.column("ask_q")
    
    # Calculate derived values
    spread = safe_spread(ask_p, bid_p)
    mid = safe_mid_price(ask_p, bid_p)
    rel_spread = safe_relative_spread(ask_p, bid_p)
    microprice = safe_microprice(bid_p, bid_q, ask_p, ask_q)
    imbalance = safe_imbalance(bid_q, ask_q)
    
    # Add calculated columns to table
    table = table.append_column("spread", spread)
    table = table.append_column("mid_price", mid)
    table = table.append_column("relative_spread", rel_spread)
    table = table.append_column("microprice", microprice)
    table = table.append_column("top_book_imbalance", imbalance)
    
    # Create aggregation keys
    keys = pa.table({
        "symbol": pa.array([symbol] * table.num_rows),
        "bucket_start_ms": bucket_start_ms,
    })
    
    # Aggregate - take last value for price/qty, mean/max for spread
    agg_result = pc.groupby(
        table,
        keys,
        {
            "bid_p": ["last"],
            "ask_p": ["last"],
            "bid_q": ["last"],
            "ask_q": ["last"],
            "spread": ["mean", "max"],
            "mid_price": ["last"],
            "relative_spread": ["last"],
            "microprice": ["last"],
            "top_book_imbalance": ["last"],
        }
    )
    
    # Build result
    symbol_arr = agg_result.column("symbol")
    bucket_arr = agg_result.column("bucket_start_ms")
    
    best_bid_last = agg_result.column("bid_p_last").flatten()
    best_ask_last = agg_result.column("ask_p_last").flatten()
    best_bid_qty_last = agg_result.column("bid_q_last").flatten()
    best_ask_qty_last = agg_result.column("ask_q_last").flatten()
    spread_mean = agg_result.column("spread_mean").flatten()
    spread_max = agg_result.column("spread_max").flatten()
    mid_price_last = agg_result.column("mid_price_last").flatten()
    relative_spread_last = agg_result.column("relative_spread_last").flatten()
    microprice = agg_result.column("microprice_last").flatten()
    top_book_imbalance_last = agg_result.column("top_book_imbalance_last").flatten()
    
    # Calculate microprice minus mid
    microprice_minus_mid = pc.subtract(
        pc.divide(microprice, mid_price_last),
        pa.scalar(1.0)
    ) if microprice.type != pa.null() else pa.null(pa.float64())
    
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
        "best_bid_last": best_bid_last,
        "best_ask_last": best_ask_last,
        "best_bid_qty_last": best_bid_qty_last,
        "best_ask_qty_last": best_ask_qty_last,
        "mid_price_last": mid_price_last,
        "spread_last": clean_numeric(pc.subtract(best_ask_last, best_bid_last)),
        "relative_spread_last": clean_numeric(relative_spread_last),
        "spread_mean": clean_numeric(spread_mean),
        "spread_max": clean_numeric(spread_max),
        "top_book_imbalance_last": clean_numeric(top_book_imbalance_last),
        "microprice_minus_mid": clean_numeric(microprice_minus_mid),
        "raw_rows_count": pa.array([table.num_rows] * agg_result.num_rows, type=pa.int64()),
    })
    
    # Ensure schema
    result = result.select(AGG_1M_SCHEMAS[StreamType.BOOK_TICKER].names)
    
    return result