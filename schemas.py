"""Data schemas for market data streams."""

from enum import Enum
from typing import Dict, Optional

import pyarrow as pa
from pyarrow import compute as pc


class StreamType(str, Enum):
    """Market data stream types."""
    KLINES_1M = "klines_1m"
    TRADES = "trades"
    BOOK_TICKER = "book_ticker"
    DEPTH_L20 = "depth_l20"
    OPEN_INTEREST = "open_interest"
    MARK_FUNDING = "mark_funding"
    LIQUIDATIONS = "liquidations"


# Schema definitions for each stream type
RAW_SCHEMAS: Dict[StreamType, pa.Schema] = {
    StreamType.KLINES_1M: pa.schema([
        ("open_time_ms", pa.int64),
        ("open", pa.float64),
        ("high", pa.float64),
        ("low", pa.float64),
        ("close", pa.float64),
        ("volume", pa.float64),
        ("close_time_ms", pa.int64),
        ("quote_volume", pa.float64),
        ("trade_count", pa.int64),
        ("taker_buy_base_vol", pa.float64),
        ("taker_buy_quote_vol", pa.float64),
    ]),
    StreamType.TRADES: pa.schema([
        ("trade_id", pa.int64),
        ("price", pa.float64),
        ("qty", pa.float64),
        ("side", pa.string),
        ("ts_exchange_ms", pa.int64),
        ("ts_local_ms", pa.int64),
    ]),
    StreamType.BOOK_TICKER: pa.schema([
        ("bid_p", pa.float64),
        ("bid_q", pa.float64),
        ("ask_p", pa.float64),
        ("ask_q", pa.float64),
        ("ts_exchange_ms", pa.int64),
        ("ts_local_ms", pa.int64),
    ]),
    StreamType.DEPTH_L20: pa.schema([
        # Bid levels 1-20
        ("bid1_p", pa.float64), ("bid1_q", pa.float64),
        ("bid2_p", pa.float64), ("bid2_q", pa.float64),
        ("bid3_p", pa.float64), ("bid3_q", pa.float64),
        ("bid4_p", pa.float64), ("bid4_q", pa.float64),
        ("bid5_p", pa.float64), ("bid5_q", pa.float64),
        ("bid6_p", pa.float64), ("bid6_q", pa.float64),
        ("bid7_p", pa.float64), ("bid7_q", pa.float64),
        ("bid8_p", pa.float64), ("bid8_q", pa.float64),
        ("bid9_p", pa.float64), ("bid9_q", pa.float64),
        ("bid10_p", pa.float64), ("bid10_q", pa.float64),
        ("bid11_p", pa.float64), ("bid11_q", pa.float64),
        ("bid12_p", pa.float64), ("bid12_q", pa.float64),
        ("bid13_p", pa.float64), ("bid13_q", pa.float64),
        ("bid14_p", pa.float64), ("bid14_q", pa.float64),
        ("bid15_p", pa.float64), ("bid15_q", pa.float64),
        ("bid16_p", pa.float64), ("bid16_q", pa.float64),
        ("bid17_p", pa.float64), ("bid17_q", pa.float64),
        ("bid18_p", pa.float64), ("bid18_q", pa.float64),
        ("bid19_p", pa.float64), ("bid19_q", pa.float64),
        ("bid20_p", pa.float64), ("bid20_q", pa.float64),
        # Ask levels 1-20
        ("ask1_p", pa.float64), ("ask1_q", pa.float64),
        ("ask2_p", pa.float64), ("ask2_q", pa.float64),
        ("ask3_p", pa.float64), ("ask3_q", pa.float64),
        ("ask4_p", pa.float64), ("ask4_q", pa.float64),
        ("ask5_p", pa.float64), ("ask5_q", pa.float64),
        ("ask6_p", pa.float64), ("ask6_q", pa.float64),
        ("ask7_p", pa.float64), ("ask7_q", pa.float64),
        ("ask8_p", pa.float64), ("ask8_q", pa.float64),
        ("ask9_p", pa.float64), ("ask9_q", pa.float64),
        ("ask10_p", pa.float64), ("ask10_q", pa.float64),
        ("ask11_p", pa.float64), ("ask11_q", pa.float64),
        ("ask12_p", pa.float64), ("ask12_q", pa.float64),
        ("ask13_p", pa.float64), ("ask13_q", pa.float64),
        ("ask14_p", pa.float64), ("ask14_q", pa.float64),
        ("ask15_p", pa.float64), ("ask15_q", pa.float64),
        ("ask16_p", pa.float64), ("ask16_q", pa.float64),
        ("ask17_p", pa.float64), ("ask17_q", pa.float64),
        ("ask18_p", pa.float64), ("ask18_q", pa.float64),
        ("ask19_p", pa.float64), ("ask19_q", pa.float64),
        ("ask20_p", pa.float64), ("ask20_q", pa.float64),
        ("ts_exchange_ms", pa.int64),
        ("ts_local_ms", pa.int64),
    ]),
    StreamType.OPEN_INTEREST: pa.schema([
        ("open_interest", pa.float64),
        ("ts_exchange_ms", pa.int64),
        ("ts_local_ms", pa.int64),
    ]),
    StreamType.MARK_FUNDING: pa.schema([
        ("mark_price", pa.float64),
        ("index_price", pa.float64),
        ("funding_rate", pa.float64),
        ("next_funding_time_ms", pa.int64),
        ("ts_exchange_ms", pa.int64),
        ("ts_local_ms", pa.int64),
    ]),
    StreamType.LIQUIDATIONS: pa.schema([
        ("side", pa.string),
        ("price", pa.float64),
        ("qty", pa.float64),
        ("ts_exchange_ms", pa.int64),
        ("ts_local_ms", pa.int64),
    ]),
}


# Normalized schema (common for all streams)
NORMALIZED_SCHEMA = pa.schema([
    ("symbol", pa.string),
    ("event_ts_ms", pa.int64),
    ("bucket_start_ms", pa.int64),
    ("bucket_start_dt", pa.timestamp("us")),
    ("date", pa.string),
    ("stream", pa.string),
    ("raw_rows_count", pa.int64),
    ("latency_ms", pa.int64),
])


# Aggregated 1m schemas for each stream
AGG_1M_SCHEMAS: Dict[StreamType, pa.Schema] = {
    StreamType.KLINES_1M: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("open", pa.float64),
        ("high", pa.float64),
        ("low", pa.float64),
        ("close", pa.float64),
        ("volume", pa.float64),
        ("trade_count", pa.int64),
        ("taker_buy_ratio", pa.float64),
        ("return_1m", pa.float64),
        ("log_return_1m", pa.float64),
        ("candle_range_pct", pa.float64),
        ("body_pct", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
    StreamType.TRADES: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("trade_count_raw", pa.int64),
        ("trade_qty_sum", pa.float64),
        ("trade_notional_sum", pa.float64),
        ("trade_vwap", pa.float64),
        ("avg_trade_size", pa.float64),
        ("max_trade_size", pa.float64),
        ("buy_qty", pa.float64),
        ("sell_qty", pa.float64),
        ("trade_imbalance_qty", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
    StreamType.BOOK_TICKER: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("best_bid_last", pa.float64),
        ("best_ask_last", pa.float64),
        ("best_bid_qty_last", pa.float64),
        ("best_ask_qty_last", pa.float64),
        ("mid_price_last", pa.float64),
        ("spread_last", pa.float64),
        ("relative_spread_last", pa.float64),
        ("spread_mean", pa.float64),
        ("spread_max", pa.float64),
        ("top_book_imbalance_last", pa.float64),
        ("microprice_minus_mid", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
    StreamType.DEPTH_L20: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("depth_mid_price", pa.float64),
        ("depth_spread", pa.float64),
        ("bid_depth_1", pa.float64),
        ("ask_depth_1", pa.float64),
        ("bid_depth_5", pa.float64),
        ("ask_depth_5", pa.float64),
        ("bid_depth_10", pa.float64),
        ("ask_depth_10", pa.float64),
        ("bid_depth_20", pa.float64),
        ("ask_depth_20", pa.float64),
        ("book_imbalance_5", pa.float64),
        ("book_imbalance_20", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
    StreamType.OPEN_INTEREST: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("open_interest_last", pa.float64),
        ("open_interest_change_1m", pa.float64),
        ("open_interest_return_1m", pa.float64),
        ("open_interest_change_5m", pa.float64),
        ("open_interest_change_15m", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
    StreamType.MARK_FUNDING: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("mark_price_last", pa.float64),
        ("index_price_last", pa.float64),
        ("funding_rate_last", pa.float64),
        ("basis_mark_index", pa.float64),
        ("mark_close_basis", pa.float64),
        ("minutes_to_funding", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
    StreamType.LIQUIDATIONS: pa.schema([
        ("symbol", pa.string),
        ("bucket_start_ms", pa.int64),
        ("bucket_start_dt", pa.timestamp("us")),
        ("date", pa.string),
        ("liquidation_count", pa.int64),
        ("liquidation_qty_sum", pa.float64),
        ("liquidation_notional_sum", pa.float64),
        ("liquidation_qty_buy", pa.float64),
        ("liquidation_qty_sell", pa.float64),
        ("liquidation_imbalance", pa.float64),
        ("raw_rows_count", pa.int64),
    ]),
}


# Final feature table schema
FINAL_SCHEMA = pa.schema([
    # ID/time
    ("symbol", pa.string),
    ("bucket_start_ms", pa.int64),
    ("bucket_start_dt", pa.timestamp("us")),
    ("date", pa.string),
    ("timeframe", pa.string),
    
    # Kline features
    ("open", pa.float64),
    ("high", pa.float64),
    ("low", pa.float64),
    ("close", pa.float64),
    ("volume", pa.float64),
    ("trade_count", pa.int64),
    ("taker_buy_ratio", pa.float64),
    ("return_1m", pa.float64),
    ("log_return_1m", pa.float64),
    ("candle_range_pct", pa.float64),
    ("body_pct", pa.float64),
    
    # Trades features
    ("trade_count_raw", pa.float64),
    ("trade_qty_sum", pa.float64),
    ("trade_notional_sum", pa.float64),
    ("trade_vwap", pa.float64),
    ("avg_trade_size", pa.float64),
    ("max_trade_size", pa.float64),
    ("buy_qty", pa.float64),
    ("sell_qty", pa.float64),
    ("trade_imbalance_qty", pa.float64),
    
    # Book ticker features
    ("best_bid_last", pa.float64),
    ("best_ask_last", pa.float64),
    ("relative_spread_last", pa.float64),
    ("spread_mean", pa.float64),
    ("spread_max", pa.float64),
    ("top_book_imbalance_last", pa.float64),
    ("microprice_minus_mid", pa.float64),
    
    # Depth L20 features
    ("depth_mid_price", pa.float64),
    ("depth_spread", pa.float64),
    ("bid_depth_5", pa.float64),
    ("ask_depth_5", pa.float64),
    ("bid_depth_20", pa.float64),
    ("ask_depth_20", pa.float64),
    ("book_imbalance_5", pa.float64),
    ("book_imbalance_20", pa.float64),
    
    # Derivatives features
    ("open_interest_last", pa.float64),
    ("open_interest_change_1m", pa.float64),
    ("open_interest_change_5m", pa.float64),
    ("mark_price_last", pa.float64),
    ("index_price_last", pa.float64),
    ("funding_rate_last", pa.float64),
    ("basis_mark_index", pa.float64),
    ("minutes_to_funding", pa.float64),
    
    # Liquidations features
    ("liquidation_count", pa.float64),
    ("liquidation_qty_sum", pa.float64),
    ("liquidation_notional_sum", pa.float64),
    ("liquidation_imbalance", pa.float64),
    
    # Rolling features
    ("return_5m", pa.float64),
    ("return_15m", pa.float64),
    ("volatility_15m", pa.float64),
    ("volatility_60m", pa.float64),
    ("volume_zscore_30m", pa.float64),
    ("trade_imbalance_mean_5m", pa.float64),
    ("book_imbalance_20_mean_5m", pa.float64),
    ("spread_mean_15m", pa.float64),
    
    # Future labels (NOT for training)
    ("future_return_5m", pa.float64),
    ("future_return_15m", pa.float64),
    ("future_return_30m", pa.float64),
    ("label_5m", pa.float64),
    ("label_15m", pa.float64),
    ("label_30m", pa.float64),
    
    # Quality flags
    ("has_trades", pa.bool_),
    ("has_book_ticker", pa.bool_),
    ("has_depth", pa.bool_),
    ("has_open_interest", pa.bool_),
    ("has_mark_funding", pa.bool_),
    ("has_liquidations", pa.bool_),
    ("raw_rows_count", pa.int64),
])


def get_stream_type_from_path(path: str) -> Optional[StreamType]:
    """Infer stream type from S3 path.
    
    Args:
        path: S3 file path
        
    Returns:
        StreamType if recognized, None otherwise
    """
    path_lower = path.lower()
    
    if "klines" in path_lower or "kline" in path_lower or "candle" in path_lower:
        return StreamType.KLINES_1M
    elif "trades" in path_lower or "trade" in path_lower:
        return StreamType.TRADES
    elif "book_ticker" in path_lower or "bookticker" in path_lower:
        return StreamType.BOOK_TICKER
    elif "depth" in path_lower:
        return StreamType.DEPTH_L20
    elif "open_interest" in path_lower or "openinterest" in path_lower:
        return StreamType.OPEN_INTEREST
    elif "mark_funding" in path_lower or "markfunding" in path_lower:
        return StreamType.MARK_FUNDING
    elif "liquidation" in path_lower:
        return StreamType.LIQUIDATIONS
    
    return None


def get_stream_type_from_schema(schema: pa.Schema) -> Optional[StreamType]:
    """Infer stream type from parquet schema.
    
    Args:
        schema: PyArrow schema
        
    Returns:
        StreamType if recognized, None otherwise
    """
    field_names = set(schema.names)
    
    # Check for klines
    if {"open", "high", "low", "close", "volume"}.issubset(field_names):
        return StreamType.KLINES_1M
    
    # Check for trades
    if {"trade_id", "price", "qty", "side"}.issubset(field_names):
        return StreamType.TRADES
    
    # Check for book ticker
    if {"bid_p", "bid_q", "ask_p", "ask_q"}.issubset(field_names):
        return StreamType.BOOK_TICKER
    
    # Check for depth L20
    if {"bid1_p", "bid1_q", "ask1_p", "ask1_q"}.issubset(field_names):
        return StreamType.DEPTH_L20
    
    # Check for open interest
    if "open_interest" in field_names and len(field_names) < 10:
        return StreamType.OPEN_INTEREST
    
    # Check for mark/funding
    if {"mark_price", "index_price", "funding_rate"}.issubset(field_names):
        return StreamType.MARK_FUNDING
    
    # Check for liquidations
    if {"side", "price", "qty"}.issubset(field_names) and "trade_id" not in field_names:
        return StreamType.LIQUIDATIONS
    
    return None