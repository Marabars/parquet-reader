"""Path utilities for S3 data organization."""

from typing import Optional
from datetime import datetime

from .config import get_config


def get_raw_path(
    stream: str,
    symbol: str,
    date: str,
) -> str:
    """Get S3 path for raw data.
    
    Args:
        stream: Stream type (e.g., 'klines_1m', 'trades')
        symbol: Trading symbol (e.g., 'BTCUSDT')
        date: Date in YYYY-MM-DD format
        
    Returns:
        S3 path prefix
    """
    config = get_config()
    return f"{config.paths.raw_prefix}/stream={stream}/symbol={symbol}/date={date}"


def get_normalized_path(
    stream: str,
    symbol: str,
    date: str,
) -> str:
    """Get S3 path for normalized data.
    
    Args:
        stream: Stream type
        symbol: Trading symbol
        date: Date in YYYY-MM-DD format
        
    Returns:
        S3 path prefix
    """
    config = get_config()
    return f"{config.paths.normalized_prefix}/stream={stream}/symbol={symbol}/date={date}"


def get_agg_1m_path(
    stream: str,
    symbol: str,
    date: str,
) -> str:
    """Get S3 path for aggregated 1m data.
    
    Args:
        stream: Stream type
        symbol: Trading symbol
        date: Date in YYYY-MM-DD format
        
    Returns:
        S3 path prefix
    """
    config = get_config()
    return f"{config.paths.agg_prefix}/stream={stream}/symbol={symbol}/date={date}"


def get_final_path(
    symbol: str,
    date: str,
    dataset: str = "features_1m",
) -> str:
    """Get S3 path for final feature table.
    
    Args:
        symbol: Trading symbol
        date: Date in YYYY-MM-DD format
        dataset: Dataset name
        
    Returns:
        S3 path prefix
    """
    config = get_config()
    return f"{config.paths.final_prefix}/dataset={dataset}/symbol={symbol}/date={date}"


def get_final_file_path(
    symbol: str,
    date: str,
    part: int = 0,
    dataset: str = "features_1m",
) -> str:
    """Get S3 file path for final feature table.
    
    Args:
        symbol: Trading symbol
        date: Date in YYYY-MM-DD format
        part: Partition number
        dataset: Dataset name
        
    Returns:
        S3 file path
    """
    config = get_config()
    bucket = config.s3.bucket
    prefix = get_final_path(symbol, date, dataset)
    
    if config.s3.url_style == "path":
        return f"{bucket}/{prefix}/part-{part:04d}.parquet"
    else:
        return f"{prefix}/part-{part:04d}.parquet"


def get_agg_1m_file_path(
    stream: str,
    symbol: str,
    date: str,
    part: int = 0,
) -> str:
    """Get S3 file path for aggregated 1m data.
    
    Args:
        stream: Stream type
        symbol: Trading symbol
        date: Date in YYYY-MM-DD format
        part: Partition number
        
    Returns:
        S3 file path
    """
    config = get_config()
    bucket = config.s3.bucket
    prefix = get_agg_1m_path(stream, symbol, date)
    
    if config.s3.url_style == "path":
        return f"{bucket}/{prefix}/part-{part:04d}.parquet"
    else:
        return f"{prefix}/part-{part:04d}.parquet"


def get_normalized_file_path(
    stream: str,
    symbol: str,
    date: str,
    part: int = 0,
) -> str:
    """Get S3 file path for normalized data.
    
    Args:
        stream: Stream type
        symbol: Trading symbol
        date: Date in YYYY-MM-DD format
        part: Partition number
        
    Returns:
        S3 file path
    """
    config = get_config()
    bucket = config.s3.bucket
    prefix = get_normalized_path(stream, symbol, date)
    
    if config.s3.url_style == "path":
        return f"{bucket}/{prefix}/part-{part:04d}.parquet"
    else:
        return f"{prefix}/part-{part:04d}.parquet"


def parse_path_components(path: str) -> Optional[dict]:
    """Parse S3 path to extract components.
    
    Args:
        path: S3 path
        
    Returns:
        Dictionary with stream, symbol, date or None
    """
    parts = path.split("/")
    result = {}
    
    for i, part in enumerate(parts):
        if "=" in part:
            key, value = part.split("=", 1)
            result[key] = value
    
    return result if result else None