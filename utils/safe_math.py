"""Safe math utilities for handling edge cases."""

from typing import Optional

import pyarrow as pa
from pyarrow import compute as pc


def safe_divide(
    numerator: pa.Array,
    denominator: pa.Array,
    fill_value: Optional[float] = None,
) -> pa.Array:
    """Safe division that handles zero denominators.
    
    Args:
        numerator: Numerator array
        denominator: Denominator array
        fill_value: Value to use when denominator is zero (default: null)
        
    Returns:
        Result array with safe division
    """
    if fill_value is None:
        # Use null for division by zero
        is_zero = pc.equal(denominator, 0)
        return pc.if_else(is_zero, pa.null(pa.float64()), pc.divide(numerator, denominator))
    else:
        # Use fill value for division by zero
        is_zero = pc.equal(denominator, 0)
        result = pc.divide(numerator, denominator)
        return pc.if_else(is_zero, pa.scalar(fill_value), result)


def safe_ratio(
    numerator: pa.Array,
    denominator: pa.Array,
) -> pa.Array:
    """Calculate ratio with null on zero denominator.
    
    Args:
        numerator: Numerator array
        denominator: Denominator array
        
    Returns:
        Ratio array
    """
    return safe_divide(numerator, denominator)


def safe_imbalance(
    buy: pa.Array,
    sell: pa.Array,
) -> pa.Array:
    """Calculate order flow imbalance.
    
    Formula: (buy - sell) / (buy + sell)
    
    Returns null when both buy and sell are zero.
    
    Args:
        buy: Buy quantity array
        sell: Sell quantity array
        
    Returns:
        Imbalance array (-1 to 1, or null)
    """
    total = pc.add(buy, sell)
    
    # Check if total is zero
    is_zero = pc.equal(total, 0)
    
    # Calculate imbalance
    diff = pc.subtract(buy, sell)
    ratio = pc.divide(diff, total)
    
    # Return null when total is zero
    return pc.if_else(is_zero, pa.null(pa.float64()), ratio)


def safe_zscore(
    value: pa.Array,
    mean: pa.Array,
    std: pa.Array,
) -> pa.Array:
    """Calculate z-score with null on zero std.
    
    Args:
        value: Value array
        mean: Mean array
        std: Standard deviation array
        
    Returns:
        Z-score array
    """
    return safe_divide(pc.subtract(value, mean), std)


def safe_log_return(
    current: pa.Array,
    previous: pa.Array,
) -> pa.Array:
    """Calculate log return safely.
    
    Args:
        current: Current price
        previous: Previous price
        
    Returns:
        Log return array
    """
    # Check for valid prices
    valid = pc.and_(pc.greater(current, 0), pc.greater(previous, 0))
    
    # Calculate ratio
    ratio = pc.divide(current, previous)
    
    # Calculate log
    log_return = pc.log(ratio)
    
    # Return null for invalid cases
    return pc.if_else(valid, log_return, pa.null(pa.float64()))


def safe_pct_change(
    current: pa.Array,
    previous: pa.Array,
) -> pa.Array:
    """Calculate percentage change safely.
    
    Args:
        current: Current value
        previous: Previous value
        
    Returns:
        Percentage change array
    """
    return safe_divide(
        pc.subtract(current, previous),
        previous,
        fill_value=0.0,
    )


def safe_microprice(
    bid_p: pa.Array,
    bid_q: pa.Array,
    ask_p: pa.Array,
    ask_q: pa.Array,
) -> pa.Array:
    """Calculate microprice (volume-weighted mid price).
    
    Microprice = (bid_p * ask_q + ask_p * bid_q) / (bid_q + ask_q)
    
    Args:
        bid_p: Best bid price
        bid_q: Best bid quantity
        ask_p: Best ask price
        ask_q: Best ask quantity
        
    Returns:
        Microprice array
    """
    total_qty = pc.add(bid_q, ask_q)
    
    # Check for zero total
    is_zero = pc.equal(total_qty, 0)
    
    # Calculate microprice
    bid_weighted = pc.multiply(bid_p, ask_q)
    ask_weighted = pc.multiply(ask_p, bid_q)
    numerator = pc.add(bid_weighted, ask_weighted)
    microprice = pc.divide(numerator, total_qty)
    
    # Return null when total is zero
    return pc.if_else(is_zero, pa.null(pa.float64()), microprice)


def safe_spread(
    ask_p: pa.Array,
    bid_p: pa.Array,
) -> pa.Array:
    """Calculate spread safely.
    
    Args:
        ask_p: Ask price
        bid_p: Bid price
        
    Returns:
        Spread array (ask - bid)
    """
    return pc.subtract(ask_p, bid_p)


def safe_relative_spread(
    ask_p: pa.Array,
    bid_p: pa.Array,
) -> pa.Array:
    """Calculate relative spread safely.
    
    Args:
        ask_p: Ask price
        bid_p: Bid price
        
    Returns:
        Relative spread array (spread / mid)
    """
    spread = pc.subtract(ask_p, bid_p)
    mid = pc.divide(pc.add(ask_p, bid_p), 2)
    
    return safe_divide(spread, mid)


def safe_mid_price(
    ask_p: pa.Array,
    bid_p: pa.Array,
) -> pa.Array:
    """Calculate mid price safely.
    
    Args:
        ask_p: Ask price
        bid_p: Bid price
        
    Returns:
        Mid price array
    """
    return pc.divide(pc.add(ask_p, bid_p), 2)


def nan_to_null(arr: pa.Array) -> pa.Array:
    """Convert NaN values to null.
    
    Args:
        arr: Input array
        
    Returns:
        Array with NaN replaced by null
    """
    if arr.type == pa.float32() or arr.type == pa.float64():
        return pc.if_else(pc.is_nan(arr), pa.null(arr.type), arr)
    return arr


def inf_to_null(arr: pa.Array) -> pa.Array:
    """Convert infinity values to null.
    
    Args:
        arr: Input array
        
    Returns:
        Array with infinity replaced by null
    """
    if arr.type == pa.float32() or arr.type == pa.float64():
        return pc.if_else(pc.is_inf(arr), pa.null(arr.type), arr)
    return arr


def clean_numeric(arr: pa.Array) -> pa.Array:
    """Clean numeric array: replace NaN and inf with null.
    
    Args:
        arr: Input array
        
    Returns:
        Cleaned array
    """
    arr = nan_to_null(arr)
    arr = inf_to_null(arr)
    return arr