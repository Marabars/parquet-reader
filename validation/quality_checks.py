"""Data quality validation functions."""

from typing import Dict, List, Optional, Tuple
import logging

import pyarrow as pa
from pyarrow import compute as pc

from ..schemas import StreamType, FINAL_SCHEMA
from ..config import get_config

logger = logging.getLogger(__name__)


class ValidationResult:
    """Result of a validation check."""
    
    def __init__(self):
        self.passed = True
        self.warnings: List[str] = []
        self.errors: List[str] = []
        self.metrics: Dict[str, float] = {}
    
    def add_warning(self, message: str):
        self.warnings.append(message)
    
    def add_error(self, message: str):
        self.errors.append(message)
        self.passed = False
    
    def add_metric(self, name: str, value: float):
        self.metrics[name] = value
    
    def __repr__(self):
        status = "PASSED" if self.passed else "FAILED"
        return f"ValidationResult({status}, {len(self.warnings)} warnings, {len(self.errors)} errors)"


def validate_table(
    table: pa.Table,
    stream_type: Optional[StreamType] = None,
    symbol: Optional[str] = None,
) -> ValidationResult:
    """Validate a table for data quality.
    
    Args:
        table: Table to validate
        stream_type: Stream type (for schema validation)
        symbol: Expected symbol
        
    Returns:
        Validation result
    """
    result = ValidationResult()
    
    if table.num_rows == 0:
        result.add_warning("Table is empty")
        return result
    
    # Basic checks
    result = _validate_no_nulls(result, table)
    result = _validate_no_duplicates(result, table)
    result = _validate_timestamp_sanity(result, table)
    
    # Stream-specific checks
    if stream_type:
        result = _validate_schema(result, table, stream_type)
    
    # Symbol check
    if symbol and "symbol" in table.schema.names:
        result = _validate_symbol(result, table, symbol)
    
    # Calculate metrics
    result = _calculate_metrics(result, table)
    
    return result


def _validate_no_nulls(result: ValidationResult, table: pa.Table) -> ValidationResult:
    """Check for null values in required columns."""
    required_cols = ["symbol", "bucket_start_ms"]
    
    for col_name in required_cols:
        if col_name in table.schema.names:
            null_count = table.column(col_name).null_count
            if null_count > 0:
                result.add_error(f"Column '{col_name}' has {null_count} null values")
    
    return result


def _validate_no_duplicates(result: ValidationResult, table: pa.Table) -> ValidationResult:
    """Check for duplicate timestamps."""
    if "bucket_start_ms" in table.schema.names and "symbol" in table.schema.names:
        # Group by symbol and bucket
        ts_col = table.column("bucket_start_ms")
        sym_col = table.column("symbol")
        
        # Simple check: count unique vs total
        unique_count = pc.count_distinct(pc.struct([sym_col, ts_col])).as_py()
        
        if unique_count < table.num_rows:
            duplicates = table.num_rows - unique_count
            result.add_warning(f"Found {duplicates} duplicate (symbol, bucket) pairs")
    
    return result


def _validate_timestamp_sanity(result: ValidationResult, table: pa.Table) -> ValidationResult:
    """Check timestamp sanity."""
    if "bucket_start_ms" not in table.schema.names:
        return result
    
    ts_col = table.column("bucket_start_ms")
    
    # Check for timestamps in the future
    import time
    now_ms = int(time.time() * 1000)
    future_count = pc.sum(pc.greater(ts_col, pa.scalar(now_ms))).as_py()
    
    if future_count > 0:
        result.add_warning(f"Found {future_count} timestamps in the future")
    
    # Check for very old timestamps (before 2020)
    min_ts = 1577836800000  # 2020-01-01 00:00:00 UTC
    old_count = pc.sum(pc.less(ts_col, pa.scalar(min_ts))).as_py()
    
    if old_count > 0:
        result.add_warning(f"Found {old_count} timestamps before 2020")
    
    return result


def _validate_schema(result: ValidationResult, table: pa.Table, stream_type: StreamType) -> ValidationResult:
    """Validate table schema matches expected schema."""
    from ..schemas import AGG_1M_SCHEMAS
    
    expected_schema = AGG_1M_SCHEMAS.get(stream_type)
    if expected_schema is None:
        return result
    
    expected_names = set(expected_schema.names)
    actual_names = set(table.schema.names)
    
    missing = expected_names - actual_names
    if missing:
        result.add_warning(f"Missing columns: {missing}")
    
    return result


def _validate_symbol(result: ValidationResult, table: pa.Table, expected_symbol: str) -> ValidationResult:
    """Check if all rows have expected symbol."""
    if "symbol" not in table.schema.names:
        return result
    
    sym_col = table.column("symbol")
    unique_symbols = pc.unique(sym_col)
    
    if unique_symbols.length() > 1:
        result.add_warning(f"Multiple symbols found: {unique_symbols.to_pylist()}")
    elif unique_symbols.length() == 1 and unique_symbols[0].as_py() != expected_symbol:
        result.add_error(f"Expected symbol '{expected_symbol}', got '{unique_symbols[0].as_py()}'")
    
    return result


def _calculate_metrics(result: ValidationResult, table: pa.Table) -> ValidationResult:
    """Calculate data quality metrics."""
    result.add_metric("num_rows", table.num_rows)
    result.add_metric("num_columns", table.num_columns)
    
    # Calculate completeness for each column
    for col_name in table.schema.names:
        col = table.column(col_name)
        total = col.length()
        non_null = total - col.null_count
        completeness = non_null / total if total > 0 else 0
        result.add_metric(f"completeness_{col_name}", completeness)
    
    return result


def validate_final_table(
    table: pa.Table,
    symbol: str = "BTCUSDT",
    min_rows: int = 1,
) -> ValidationResult:
    """Validate the final ML-ready table.
    
    Args:
        table: Final table to validate
        symbol: Expected symbol
        min_rows: Minimum expected rows
        
    Returns:
        Validation result
    """
    result = ValidationResult()
    
    if table.num_rows == 0:
        result.add_error("Final table is empty")
        return result
    
    if table.num_rows < min_rows:
        result.add_warning(f"Table has fewer rows than expected: {table.num_rows} < {min_rows}")
    
    # Check required columns
    required = ["symbol", "bucket_start_ms", "close", "volume"]
    for col in required:
        if col not in table.schema.names:
            result.add_error(f"Missing required column: {col}")
    
    # Check quality flags
    quality_flags = [
        "has_trades", "has_book_ticker", "has_depth",
        "has_open_interest", "has_mark_funding", "has_liquidations"
    ]
    
    for flag in quality_flags:
        if flag in table.schema.names:
            flag_col = table.column(flag)
            coverage = pc.sum(pc.if_else(flag_col, 1, 0)).as_py() / table.num_rows
            result.add_metric(f"coverage_{flag}", coverage)
            
            if coverage < 0.5:
                result.add_warning(f"Low coverage for {flag}: {coverage:.1%}")
    
    # Check for stale data
    if "bucket_start_ms" in table.schema.names:
        ts_col = table.column("bucket_start_ms")
        max_ts = pc.max(ts_col).as_py()
        import time
        now_ms = int(time.time() * 1000)
        age_minutes = (now_ms - max_ts) / 60000
        
        result.add_metric("data_age_minutes", age_minutes)
        
        if age_minutes > 60:
            result.add_warning(f"Data is stale: {age_minutes:.0f} minutes old")
    
    return result


def check_data_coverage(
    tables: Dict[StreamType, pa.Table],
    symbol: str,
    date: str,
) -> ValidationResult:
    """Check data coverage across all stream types.
    
    Args:
        tables: Dictionary of stream type to table
        symbol: Trading symbol
        date: Date string
        
    Returns:
        Validation result
    """
    result = ValidationResult()
    
    total_expected = 1440  # 1 minute per day
    
    for stream_type, table in tables.items():
        if table is None or table.num_rows == 0:
            result.add_warning(f"No data for {stream_type.value} on {date}")
            result.add_metric(f"coverage_{stream_type.value}", 0)
        else:
            coverage = table.num_rows / total_expected
            result.add_metric(f"coverage_{stream_type.value}", coverage)
            
            if coverage < 0.5:
                result.add_warning(f"Low coverage for {stream_type.value}: {coverage:.1%}")
    
    return result