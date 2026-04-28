"""Logging utilities for the ETL application."""

import logging
import sys
from typing import Optional
from pathlib import Path

from .config import get_config


def setup_logging(
    level: Optional[str] = None,
    log_file: Optional[Path] = None,
    format_string: Optional[str] = None,
) -> logging.Logger:
    """Setup logging configuration.
    
    Args:
        level: Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file: Optional file path for logging
        format_string: Custom format string
        
    Returns:
        Configured logger
    """
    config = get_config()
    
    if level is None:
        level = config.processing.log_level
    
    if format_string is None:
        format_string = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    
    # Create formatter
    formatter = logging.Formatter(format_string)
    
    # Setup root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, level.upper()))
    
    # Remove existing handlers
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)
    
    # File handler (if specified)
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)
    
    return root_logger


def get_logger(name: str) -> logging.Logger:
    """Get a logger instance.
    
    Args:
        name: Logger name (usually __name__)
        
    Returns:
        Logger instance
    """
    return logging.getLogger(name)


class LogContext:
    """Context manager for temporary log level changes."""
    
    def __init__(self, logger: logging.Logger, level: str):
        self.logger = logger
        self.level = getattr(logging, level.upper())
        self.original_level = None
    
    def __enter__(self):
        self.original_level = self.logger.level
        self.logger.setLevel(self.level)
        return self.logger
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.logger.setLevel(self.original_level)


class ProgressLogger:
    """Logger for tracking progress of long-running operations."""
    
    def __init__(
        self,
        logger: logging.Logger,
        total: int,
        name: str = "items",
        step: int = 100,
    ):
        self.logger = logger
        self.total = total
        self.name = name
        self.step = step
        self.current = 0
    
    def update(self, n: int = 1):
        """Update progress.
        
        Args:
            n: Number of items processed
        """
        self.current += n
        if self.current % self.step == 0 or self.current == self.total:
            pct = (self.current / self.total) * 100
            self.logger.info(f"Progress: {self.current}/{self.total} {self.name} ({pct:.1f}%)")
    
    def finish(self):
        """Mark as finished."""
        self.logger.info(f"Completed: {self.total}/{self.total} {self.name} (100%)")


def log_table_info(table, name: str = "Table"):
    """Log information about a PyArrow table.
    
    Args:
        table: PyArrow table
        name: Table name for logging
    """
    logger = get_logger(__name__)
    logger.info(f"{name}: {table.num_rows} rows, {table.num_columns} columns")
    logger.info(f"Columns: {', '.join(table.schema.names)}")