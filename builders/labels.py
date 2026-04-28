"""Future labels calculator."""

from typing import Optional, List

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import FINAL_SCHEMA
from ..config import get_config
from ..utils.safe_math import clean_numeric


def add_labels(
    table: pa.Table,
    horizons: Optional[List[int]] = None,
    fee: Optional[float] = None,
    alphas: Optional[List[float]] = None,
) -> pa.Table:
    """Add future return labels to the table.
    
    Labels are NOT added as features - they are for training only.
    
    Args:
        table: Input table with close prices
        horizons: List of horizons in minutes (default: [5, 15, 30])
        fee: Trading fee (default from config)
        alphas: List of alpha thresholds (default from config)
        
    Returns:
        Table with future labels (for training/evaluation only)
    """
    if table.num_rows == 0:
        return table
    
    config = get_config()
    
    if horizons is None:
        horizons = config.dataset.forward_windows
    
    if fee is None:
        fee = config.dataset.fee
    
    if alphas is None:
        alphas = config.dataset.alphas
    
    # Ensure table is sorted by bucket_start_ms
    if "bucket_start_ms" in table.schema.names:
        sorted_indices = pc.lexsort([table.column("bucket_start_ms")])
        table = table.take(sorted_indices)
    
    result_cols = list(table.columns)
    
    # Calculate future returns for each horizon
    for h in horizons:
        # Future return
        future_return = _future_return(table, h, f"future_return_{h}m")
        result_cols.append(future_return)
        
        # Net future return (after fees)
        net_return = _net_future_return(future_return, fee, f"net_future_return_{h}m")
        
        # Labels for each alpha
        for alpha in alphas:
            label = _create_label(net_return, alpha, f"label_{h}m_{int(alpha*10000)}")
            result_cols.append(label)
    
    # Build result table
    result = pa.table(result_cols)
    
    return result


def _future_return(table: pa.Table, horizon: int, name: str) -> pa.Array:
    """Calculate future return.
    
    Args:
        table: Input table
        horizon: Horizon in minutes
        name: Output column name
        
    Returns:
        Future return array
    """
    close = table.column("close")
    
    # Shift close forward by horizon (future)
    future_close = pc.shift(close, -horizon)
    
    # Calculate return: future_close / current - 1
    return_arr = pc.subtract(pc.divide(future_close, close), pa.scalar(1.0))
    
    # Set last 'horizon' rows to null (no future data)
    for i in range(horizon):
        return_arr = pc.if_else(
            pc.equal(pa.scalar(i), pa.scalar(0)),
            pa.null(pa.float64()),
            return_arr
        )
    
    return clean_numeric(return_arr).rename(name)


def _net_future_return(future_return: pa.Array, fee: float, name: str) -> pa.Array:
    """Calculate net future return after fees.
    
    Args:
        future_return: Future return array
        fee: Trading fee (both sides)
        name: Output column name
        
    Returns:
        Net return array
    """
    # Net return = future_return - 2 * fee (assuming both entry and exit)
    return pc.subtract(future_return, pa.scalar(2 * fee)).rename(name)


def _create_label(net_return: pa.Array, alpha: float, name: str) -> pa.Array:
    """Create label based on net return and alpha threshold.
    
    Args:
        net_return: Net future return array
        alpha: Threshold for labeling
        name: Output column name
        
    Returns:
        Label array: 1 (long), -1 (short), 0 (hold)
    """
    # Long: net_return > alpha
    is_long = pc.greater(net_return, pa.scalar(alpha))
    
    # Short: net_return < -alpha
    is_short = pc.less(net_return, pa.scalar(-alpha))
    
    # Hold: -alpha <= net_return <= alpha
    is_hold = pc.and_(
        pc.greater_equal(net_return, pa.scalar(-alpha)),
        pc.less_equal(net_return, pa.scalar(alpha))
    )
    
    # Create label: 1 for long, -1 for short, 0 for hold
    label = pa.array([0] * net_return.length, type=pa.float64())
    label = pc.if_else(is_long, pa.scalar(1.0), label)
    label = pc.if_else(is_short, pa.scalar(-1.0), label)
    
    return label.rename(name)


def get_feature_columns(table: pa.Table) -> List[str]:
    """Get list of feature columns (excluding labels).
    
    Args:
        table: Final table with features and labels
        
    Returns:
        List of feature column names
    """
    # Columns to exclude (labels and IDs)
    exclude = {
        "symbol", "bucket_start_ms", "bucket_start_dt", "date", "timeframe",
        "future_return_5m", "future_return_15m", "future_return_30m",
    }
    
    # Also exclude any column starting with "label_" or "future_"
    exclude_patterns = ["label_", "future_return_", "net_future_return_"]
    
    features = []
    for name in table.schema.names:
        if name in exclude:
            continue
        if any(name.startswith(p) for p in exclude_patterns):
            continue
        features.append(name)
    
    return features


def get_label_columns(table: pa.Table) -> List[str]:
    """Get list of label columns.
    
    Args:
        table: Final table with features and labels
        
    Returns:
        List of label column names
    """
    label_cols = []
    for name in table.schema.names:
        if name.startswith("label_"):
            label_cols.append(name)
    
    return label_cols