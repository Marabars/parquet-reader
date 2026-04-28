"""Time utilities for bucket calculation and normalization."""

from datetime import datetime, timezone
from typing import Optional, Tuple

import pyarrow as pa
from pyarrow import compute as pc


# Constants
MINUTE_MS = 60_000
HOUR_MS = 3_600_000
DAY_MS = 86_400_000


def calculate_bucket_start_ms(timestamp_ms: int) -> int:
    """Calculate bucket start (floor to minute).
    
    Args:
        timestamp_ms: Timestamp in milliseconds
        
    Returns:
        Bucket start in milliseconds (aligned to minute)
    """
    return (timestamp_ms // MINUTE_MS) * MINUTE_MS


def ms_to_datetime(timestamp_ms: int) -> datetime:
    """Convert milliseconds to datetime (UTC).
    
    Args:
        timestamp_ms: Timestamp in milliseconds
        
    Returns:
        UTC datetime
    """
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)


def datetime_to_ms(dt: datetime) -> int:
    """Convert datetime to milliseconds (UTC).
    
    Args:
        dt: Datetime in UTC
        
    Returns:
        Timestamp in milliseconds
    """
    return int(dt.timestamp() * 1000)


def format_date_from_ms(timestamp_ms: int) -> str:
    """Format date string from milliseconds.
    
    Args:
        timestamp_ms: Timestamp in milliseconds
        
    Returns:
        Date string in YYYY-MM-DD format
    """
    dt = ms_to_datetime(timestamp_ms)
    return dt.strftime("%Y-%m-%d")


def normalize_timestamps(
    table: pa.Table,
    ts_exchange_col: str = "ts_exchange_ms",
    ts_local_col: str = "ts_local_ms",
) -> pa.Table:
    """Normalize timestamps in a table.
    
    Adds:
    - event_ts_ms: preferred exchange timestamp, fallback to local
    - bucket_start_ms: aligned to minute
    - bucket_start_dt: UTC datetime
    - date: YYYY-MM-DD string
    - latency_ms: ts_local - ts_exchange (if both available)
    
    Args:
        table: Input PyArrow table
        ts_exchange_col: Name of exchange timestamp column
        ts_local_col: Name of local timestamp column
        
    Returns:
        Table with normalized timestamp columns
    """
    # Determine event_ts_ms
    has_exchange = ts_exchange_col in table.schema.names
    has_local = ts_local_col in table.schema.names
    
    if has_exchange and has_local:
        # Use exchange timestamp if valid, otherwise fallback to local
        exchange_ts = table.column(ts_exchange_col)
        local_ts = table.column(ts_local_col)
        
        # Check if exchange_ts is valid (> 0)
        valid_exchange = pc.greater(exchange_ts, 0)
        
        # Use coalesce: exchange if valid, else local
        event_ts_ms = pc.if_else(valid_exchange, exchange_ts, local_ts)
        
        # Calculate latency
        latency_ms = pc.subtract(local_ts, exchange_ts)
        # Set latency to null where exchange was not valid
        latency_ms = pc.if_else(valid_exchange, latency_ms, pa.null(pa.int64()))
    elif has_local:
        event_ts_ms = table.column(ts_local_col)
        latency_ms = pa.array([None] * table.num_rows, type=pa.int64())
    elif has_exchange:
        event_ts_ms = table.column(ts_exchange_col)
        latency_ms = pa.array([None] * table.num_rows, type=pa.int64())
    else:
        raise ValueError(f"No timestamp columns found: {ts_exchange_col}, {ts_local_col}")
    
    # Calculate bucket_start_ms
    bucket_start_ms = pc.floor_divide(event_ts_ms, MINUTE_MS)
    bucket_start_ms = pc.multiply(bucket_start_ms, MINUTE_MS)
    
    # Convert to datetime
    bucket_start_dt = pc.utf8_slice_codeunits(
        pc.strftime(pc.cast(bucket_start_ms, pa.timestamp("ms")), "%Y-%m-%dT%H:%M:%S"),
        0, 19
    )
    # Parse as timestamp
    bucket_start_dt = pc.to_timestamp(bucket_start_dt, "%Y-%m-%dT%H:%M:%S")
    
    # Format date
    date_str = pc.strftime(pc.cast(bucket_start_ms, pa.timestamp("ms")), "%Y-%m-%d")
    
    # Build result table
    new_columns = [
        event_ts_ms.rename("event_ts_ms"),
        bucket_start_ms.rename("bucket_start_ms"),
        bucket_start_dt.rename("bucket_start_dt"),
        date_str.rename("date"),
        latency_ms.rename("latency_ms"),
    ]
    
    # Combine with original columns
    return pa.table(new_columns + table.columns)


def get_date_range(start_date: str, end_date: str) -> list[str]:
    """Get list of dates between start and end (inclusive).
    
    Args:
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format
        
    Returns:
        List of date strings
    """
    from datetime import timedelta
    
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    
    dates = []
    current = start
    while current <= end:
        dates.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)
    
    return dates


def validate_timestamp_sanity(
    table: pa.Table,
    max_future_ms: int = 60_000,  # Allow 1 minute in future
) -> Tuple[int, int]:
    """Validate timestamp sanity.
    
    Args:
        table: Table with event_ts_ms column
        max_future_ms: Maximum allowed future timestamp
        
    Returns:
        (valid_count, invalid_count)
    """
    if "event_ts_ms" not in table.schema.names:
        return 0, table.num_rows
    
    now_ms = datetime_to_ms(datetime.now(timezone.utc))
    max_allowed = now_ms + max_future_ms
    
    event_ts = table.column("event_ts_ms")
    valid = pc.less_equal(event_ts, max_allowed)
    
    valid_count = pc.sum(pc.cast(valid, pa.int64())).as_py()
    invalid_count = table.num_rows - valid_count
    
    return valid_count, invalid_count