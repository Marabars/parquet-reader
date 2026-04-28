"""Trades aggregator to 1-minute buckets."""

from typing import Optional

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, AGG_1M_SCHEMAS
from ..utils.time import MINUTE_MS
from ..utils.safe_math import (
    safe_ratio,
    safe_imbalance,
    clean_numeric,
)


def aggregate_trades_1m(
    table: pa.Table,
    symbol: str,
) -> pa.Table:
    """Aggregate trades to 1-minute buckets.
    
    Args:
        table: Input table with trades data
        symbol: Trading symbol
        
    Returns:
        Aggregated table with 1 row per minute
    """
    if table.num_rows == 0:
        return pa.table({}, schema=AGG_1M_SCHEMAS[StreamType.TRADES])
    
    # Determine timestamp column
    ts_col = "event_ts_ms"
    if ts_col not in table.schema.names:
        for col in ["ts_exchange_ms", "ts_local_ms"]:
            if col in table.schema.names:
                ts_col = col
                break
        else:
            raise ValueError("No timestamp column found in trades data")
    
    # Calculate bucket_start_ms
    ts_array = table.column(ts_col)
    bucket_start_ms = pc.floor_divide(ts_array, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Prepare columns
    price = table.column("price")
    qty = table.column("qty")
    side = table.column("side")
    
    # Determine buy/sell from side
    # side can be: "buy", "sell", "BUY", "SELL", or numeric
    side_lower = pc.utf8_lower(side)
    is_buy = pc.equal(side_lower, pc.scalar("buy"))
    is_sell = pc.equal(side_lower, pc.scalar("sell"))
    
    # Calculate notional
    notional = pc.multiply(price, qty)
    
    # Create aggregation keys
    keys = pa.table({
        "symbol": pa.array([symbol] * table.num_rows),
        "bucket_start_ms": bucket_start_ms,
    })
    
    # Aggregate
    agg_result = pc.groupby(
        table,
        keys,
        {
            "price": ["count"],
            "qty": ["sum", "mean", "max"],
            "notional": ["sum"],
        }
    )
    
    # Also aggregate by side
    # Add bucket to table for side aggregation
    table_with_bucket = table.append_column("bucket_start_ms", bucket_start_ms)
    
    # Filter buy trades
    buy_mask = pc.equal(pc.utf8_lower(table_with_bucket.column("side")), pc.scalar("buy"))
    sell_mask = pc.equal(pc.utf8_lower(table_with_bucket.column("side")), pc.scalar("sell"))
    
    buy_table = table_with_bucket.filter(buy_mask)
    sell_table = table_with_bucket.filter(sell_mask)
    
    # Aggregate buy side
    if buy_table.num_rows > 0:
        buy_keys = pa.table({
            "symbol": pa.array([symbol] * buy_table.num_rows),
            "bucket_start_ms": buy_table.column("bucket_start_ms"),
        })
        buy_agg = pc.groupby(buy_table, buy_keys, {"qty": ["sum"]})
        buy_qty_map = dict(zip(
            buy_agg.column("bucket_start_ms").to_pylist(),
            buy_agg.column("qty_sum").flatten().to_pylist()
        ))
    else:
        buy_qty_map = {}
    
    # Aggregate sell side
    if sell_table.num_rows > 0:
        sell_keys = pa.table({
            "symbol": pa.array([symbol] * sell_table.num_rows),
            "bucket_start_ms": sell_table.column("bucket_start_ms"),
        })
        sell_agg = pc.groupby(sell_table, sell_keys, {"qty": ["sum"]})
        sell_qty_map = dict(zip(
            sell_agg.column("bucket_start_ms").to_pylist(),
            sell_agg.column("qty_sum").flatten().to_pylist()
        ))
    else:
        sell_qty_map = {}
    
    # Build result arrays
    symbol_arr = agg_result.column("symbol")
    bucket_arr = agg_result.column("bucket_start_ms")
    
    trade_count_raw = agg_result.column("price_count").flatten()
    trade_qty_sum = agg_result.column("qty_sum").flatten()
    trade_notional_sum = agg_result.column("notional_sum").flatten()
    avg_trade_size = agg_result.column("qty_mean").flatten()
    max_trade_size = agg_result.column("qty_max").flatten()
    
    # VWAP
    trade_vwap = safe_ratio(trade_notional_sum, trade_qty_sum)
    
    # Get buy/sell qty from maps
    buy_qty_list = []
    sell_qty_list = []
    for bucket in bucket_arr.to_pylist():
        buy_qty_list.append(buy_qty_map.get(bucket, 0.0))
        sell_qty_list.append(sell_qty_map.get(bucket, 0.0))
    
    buy_qty_arr = pa.array(buy_qty_list, type=pa.float64())
    sell_qty_arr = pa.array(sell_qty_list, type=pa.float64())
    
    # Trade imbalance
    trade_imbalance_qty = safe_imbalance(buy_qty_arr, sell_qty_arr)
    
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
        "trade_count_raw": trade_count_raw,
        "trade_qty_sum": trade_qty_sum,
        "trade_notional_sum": trade_notional_sum,
        "trade_vwap": clean_numeric(trade_vwap),
        "avg_trade_size": avg_trade_size,
        "max_trade_size": max_trade_size,
        "buy_qty": buy_qty_arr,
        "sell_qty": sell_qty_arr,
        "trade_imbalance_qty": clean_numeric(trade_imbalance_qty),
        "raw_rows_count": pa.array([table.num_rows] * agg_result.num_rows, type=pa.int64()),
    })
    
    # Ensure schema
    result = result.select(AGG_1M_SCHEMAS[StreamType.TRADES].names)
    
    return result