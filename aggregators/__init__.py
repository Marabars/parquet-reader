"""Aggregators package - aggregates market data streams to 1-minute buckets."""

from .klines import aggregate_klines_1m
from .trades import aggregate_trades_1m
from .book_ticker import aggregate_book_ticker_1m
from .depth_l20 import aggregate_depth_l20_1m
from .open_interest import aggregate_open_interest_1m
from .mark_funding import aggregate_mark_funding_1m
from .liquidations import aggregate_liquidations_1m

__all__ = [
    "aggregate_klines_1m",
    "aggregate_trades_1m",
    "aggregate_book_ticker_1m",
    "aggregate_depth_l20_1m",
    "aggregate_open_interest_1m",
    "aggregate_mark_funding_1m",
    "aggregate_liquidations_1m",
]


def get_aggregator(stream_type: str):
    """Get aggregator function for stream type.
    
    Args:
        stream_type: Stream type string
        
    Returns:
        Aggregator function
    """
    stream_type = stream_type.lower()
    
    if stream_type in ("klines_1m", "klines", "candles"):
        return aggregate_klines_1m
    elif stream_type in ("trades", "trade"):
        return aggregate_trades_1m
    elif stream_type in ("book_ticker", "bookticker"):
        return aggregate_book_ticker_1m
    elif stream_type in ("depth_l20", "depth", "depth20"):
        return aggregate_depth_l20_1m
    elif stream_type in ("open_interest", "openinterest", "oi"):
        return aggregate_open_interest_1m
    elif stream_type in ("mark_funding", "markfunding"):
        return aggregate_mark_funding_1m
    elif stream_type in ("liquidations", "liquidation"):
        return aggregate_liquidations_1m
    else:
        raise ValueError(f"Unknown stream type: {stream_type}")