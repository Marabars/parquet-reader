"""Rolling features calculator."""

from typing import Optional, List

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import FINAL_SCHEMA
from ..utils.safe_math import clean_numeric


def add_rolling_features(
    table: pa.Table,
    windows: Optional[dict] = None,
) -> pa.Table:
    """Add rolling features to the table.
    
    Features added:
    - return_5m, return_15m: Rolling returns
    - volatility_15m, volatility_60m: Rolling volatility
    - volume_zscore_30m: Volume z-score
    - trade_imbalance_mean_5m: Rolling trade imbalance
    - book_imbalance_20_mean_5m: Rolling book imbalance
    - spread_mean_15m: Rolling spread mean
    
    Args:
        table: Input table with close, volume, etc.
        windows: Custom windows (default: standard windows)
        
    Returns:
        Table with rolling features
    """
    if table.num_rows == 0:
        return table
    
    if windows is None:
        windows = {
            "return_5m": 5,
            "return_15m": 15,
            "volatility_15m": 15,
            "volatility_60m": 60,
            "volume_zscore_30m": 30,
            "trade_imbalance_mean_5m": 5,
            "book_imbalance_20_mean_5m": 5,
            "spread_mean_15m": 15,
        }
    
    # Ensure table is sorted by bucket_start_ms
    if "bucket_start_ms" in table.schema.names:
        sorted_indices = pc.lexsort([table.column("bucket_start_ms")])
        table = table.take(sorted_indices)
    
    result_cols = list(table.columns)
    
    # Return 5m
    if "close" in table.schema.names and "return_5m" in windows:
        result_cols.append(_rolling_return(table, 5, "return_5m"))
    
    # Return 15m
    if "close" in table.schema.names and "return_15m" in windows:
        result_cols.append(_rolling_return(table, 15, "return_15m"))
    
    # Volatility 15m
    if "log_return_1m" in table.schema.names and "volatility_15m" in windows:
        result_cols.append(_rolling_std(table, "log_return_1m", 15, "volatility_15m"))
    
    # Volatility 60m
    if "log_return_1m" in table.schema.names and "volatility_60m" in windows:
        result_cols.append(_rolling_std(table, "log_return_1m", 60, "volatility_60m"))
    
    # Volume z-score 30m
    if "volume" in table.schema.names and "volume_zscore_30m" in windows:
        result_cols.append(_rolling_zscore(table, "volume", 30, "volume_zscore_30m"))
    
    # Trade imbalance mean 5m
    if "trade_imbalance_qty" in table.schema.names and "trade_imbalance_mean_5m" in windows:
        result_cols.append(_rolling_mean(table, "trade_imbalance_qty", 5, "trade_imbalance_mean_5m"))
    
    # Book imbalance 20 mean 5m
    if "book_imbalance_20" in table.schema.names and "book_imbalance_20_mean_5m" in windows:
        result_cols.append(_rolling_mean(table, "book_imbalance_20", 5, "book_imbalance_20_mean_5m"))
    
    # Spread mean 15m
    if "relative_spread_last" in table.schema.names and "spread_mean_15m" in windows:
        result_cols.append(_rolling_mean(table, "relative_spread_last", 15, "spread_mean_15m"))
    
    # Build result table
    result = pa.table(result_cols)
    
    # Ensure schema includes new columns
    existing_names = set(table.schema.names)
    new_names = [c for c in result.schema.names if c not in existing_names]
    
    return result


def _rolling_return(table: pa.Table, window: int, name: str) -> pa.Array:
    """Calculate rolling return.
    
    Args:
        table: Input table
        window: Window size in minutes
        name: Output column name
        
    Returns:
        Rolling return array
    """
    close = table.column("close")
    
    # Shift close by window
    shifted = pc.shift(close, window)
    
    # Calculate return: current / shifted - 1
    return_arr = pc.subtract(pc.divide(close, shifted), pa.scalar(1.0))
    
    # Set first 'window' rows to null
    for i in range(window):
        return_arr = pc.if_else(
            pc.equal(pa.scalar(i), pa.scalar(0)),
            pa.null(pa.float64()),
            return_arr
        )
    
    return clean_numeric(return_arr).rename(name)


def _rolling_std(table: pa.Table, col_name: str, window: int, name: str) -> pa.Array:
    """Calculate rolling standard deviation.
    
    Args:
        table: Input table
        col_name: Column to calculate std on
        window: Window size
        name: Output column name
        
    Returns:
        Rolling std array
    """
    col = table.column(col_name)
    
    # Calculate rolling std using expanding window then shift
    # PyArrow doesn't have built-in rolling std, so we use a simple approach
    result = []
    
    for i in range(table.num_rows):
        if i < window - 1:
            result.append(None)
        else:
            # Get window values
            window_vals = [col[j].as_py() for j in range(i - window + 1, i + 1)]
            # Filter out None values
            window_vals = [v for v in window_vals if v is not None]
            if len(window_vals) >= window:
                import statistics
                std = statistics.stdev(window_vals)
                result.append(std)
            else:
                result.append(None)
    
    return pa.array(result, type=pa.float64()).rename(name)


def _rolling_mean(table: pa.Table, col_name: str, window: int, name: str) -> pa.Array:
    """Calculate rolling mean.
    
    Args:
        table: Input table
        col_name: Column to calculate mean on
        window: Window size
        name: Output column name
        
    Returns:
        Rolling mean array
    """
    col = table.column(col_name)
    
    result = []
    
    for i in range(table.num_rows):
        if i < window - 1:
            result.append(None)
        else:
            # Get window values
            window_vals = [col[j].as_py() for j in range(i - window + 1, i + 1)]
            # Filter out None values
            window_vals = [v for v in window_vals if v is not None]
            if window_vals:
                mean = sum(window_vals) / len(window_vals)
                result.append(mean)
            else:
                result.append(None)
    
    return pa.array(result, type=pa.float64()).rename(name)


def _rolling_zscore(table: pa.Table, col_name: str, window: int, name: str) -> pa.Array:
    """Calculate rolling z-score.
    
    Args:
        table: Input table
        col_name: Column to calculate z-score on
        window: Window size for mean/std
        name: Output column name
        
    Returns:
        Rolling z-score array
    """
    col = table.column(col_name)
    
    result = []
    
    for i in range(table.num_rows):
        if i < window - 1:
            result.append(None)
        else:
            # Get window values
            window_vals = [col[j].as_py() for j in range(i - window + 1, i + 1)]
            # Filter out None values
            window_vals = [v for v in window_vals if v is not None]
            current_val = col[i].as_py()
            
            if len(window_vals) >= window and current_val is not None:
                import statistics
                mean = statistics.mean(window_vals)
                std = statistics.stdev(window_vals)
                if std > 0:
                    zscore = (current_val - mean) / std
                    result.append(zscore)
                else:
                    result.append(None)
            else:
                result.append(None)
    
    return pa.array(result, type=pa.float64()).rename(name)