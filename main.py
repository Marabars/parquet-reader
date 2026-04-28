"""Main CLI application for market data ETL."""

import argparse
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, List

import pyarrow as pa

from .config import get_config, load_config
from .s3_client import S3Client
from .schemas import StreamType, infer_stream_type
from .paths import (
    get_raw_path, get_normalized_path, get_agg_1m_path, get_final_path,
    list_raw_files, list_normalized_files, list_agg_1m_files
)
from .aggregators import get_aggregator
from .builders.final_1m import build_final_table
from .builders.rolling_features import add_rolling_features
from .builders.labels import add_labels
from .utils.time import get_date_range, calculate_bucket_start_ms
from .utils.logging import setup_logging, get_logger, log_table_info
from .validation.quality_checks import validate_table, validate_final_table
from .validation.reports import ValidationReport, generate_final_table_report, print_metrics

logger = get_logger(__name__)


def cmd_inspect(args):
    """Inspect raw data files."""
    setup_logging(level=args.log_level)
    
    config = get_config()
    s3 = S3Client(config.s3)
    
    # List raw files
    raw_path = get_raw_path(args.symbol, args.date)
    files = s3.list_files(raw_path)
    
    print(f"\nRaw files for {args.symbol} on {args.date}:")
    print(f"Path: {raw_path}")
    print(f"Found {len(files)} files:\n")
    
    # Group by stream type
    by_type = {}
    for f in files:
        st = infer_stream_type(f)
        if st not in by_type:
            by_type[st] = []
        by_type[st].append(f)
    
    for stream_type, file_list in sorted(by_type.items(), key=lambda x: x[0].value if x[0] else ""):
        print(f"  {stream_type.value}: {len(file_list)} files")
        if args.verbose and file_list:
            for f in file_list[:5]:
                print(f"    - {Path(f).name}")
            if len(file_list) > 5:
                print(f"    ... and {len(file_list) - 5} more")
    
    # Preview first file
    if args.preview and files:
        print("\n--- Preview ---")
        stream_type = infer_stream_type(files[0])
        if stream_type:
            table = s3.read_parquet(files[0])
            log_table_info(table, "Preview")
            
            # Show sample data
            print("\nFirst 3 rows:")
            print(table.slice(0, 3).to_pandas().to_string())


def cmd_normalize(args):
    """Normalize raw data to normalized format."""
    setup_logging(level=args.log_level)
    
    config = get_config()
    s3 = S3Client(config.s3)
    
    raw_path = get_raw_path(args.symbol, args.date)
    files = s3.list_files(raw_path)
    
    if not files:
        logger.warning(f"No files found at {raw_path}")
        return
    
    # Process each stream type
    processed = 0
    for file_path in files:
        stream_type = infer_stream_type(file_path)
        if stream_type is None:
            logger.warning(f"Cannot infer stream type for {file_path}")
            continue
        
        logger.info(f"Processing {stream_type.value}: {Path(file_path).name}")
        
        # Read raw data
        raw_table = s3.read_parquet(file_path)
        
        # Normalize (placeholder - would apply stream-specific normalization)
        normalized_table = raw_table
        
        # Write normalized
        norm_path = get_normalized_path(args.symbol, args.date, stream_type)
        s3.write_parquet(normalized_table, norm_path)
        
        processed += 1
        logger.info(f"Wrote {normalized_table.num_rows} rows to {norm_path}")
    
    logger.info(f"Normalized {processed} files")


def cmd_aggregate(args):
    """Aggregate normalized data to 1-minute buckets."""
    setup_logging(level=args.log_level)
    
    config = get_config()
    s3 = S3Client(config.s3)
    
    stream_type = StreamType(args.stream)
    norm_path = get_normalized_path(args.symbol, args.date, stream_type)
    
    # Check if normalized data exists
    files = s3.list_files(norm_path)
    if not files:
        logger.warning(f"No normalized files at {norm_path}")
        return
    
    # Read and combine all normalized files
    tables = []
    for f in files:
        t = s3.read_parquet(f)
        tables.append(t)
    
    if not tables:
        logger.warning("No data to aggregate")
        return
    
    combined = pa.concat_tables(tables)
    logger.info(f"Combined {len(tables)} files: {combined.num_rows} rows")
    
    # Aggregate
    aggregator = get_aggregator(stream_type)
    agg_table = aggregator(combined, args.symbol)
    
    # Write aggregated
    agg_path = get_agg_1m_path(args.symbol, args.date, stream_type)
    s3.write_parquet(agg_table, agg_path)
    
    logger.info(f"Wrote {agg_table.num_rows} aggregated rows to {agg_path}")
    log_table_info(agg_table, "Aggregated")


def cmd_aggregate_all(args):
    """Aggregate all stream types for a date."""
    setup_logging(level=args.log_level)
    
    for stream_type in StreamType:
        if stream_type == StreamType.UNKNOWN:
            continue
        
        logger.info(f"Aggregating {stream_type.value}")
        
        # Build args object for cmd_aggregate
        class Args:
            symbol = args.symbol
            date = args.date
            stream = stream_type.value
            log_level = args.log_level
        
        try:
            cmd_aggregate(Args())
        except Exception as e:
            logger.error(f"Failed to aggregate {stream_type.value}: {e}")


def cmd_build_final(args):
    """Build final ML-ready table."""
    setup_logging(level=args.log_level)
    
    config = get_config()
    s3 = S3Client(config.s3)
    
    # Load all aggregated streams
    tables = {}
    for stream_type in StreamType:
        if stream_type == StreamType.UNKNOWN:
            continue
        
        agg_path = get_agg_1m_path(args.symbol, args.date, stream_type)
        files = s3.list_files(agg_path)
        
        if files:
            # Read and combine
            stream_tables = [s3.read_parquet(f) for f in files]
            tables[stream_type] = pa.concat_tables(stream_tables)
            logger.info(f"Loaded {stream_type.value}: {tables[stream_type].num_rows} rows")
        else:
            tables[stream_type] = None
            logger.warning(f"No data for {stream_type.value}")
    
    # Build final table
    final_table = build_final_table(
        klines_agg=tables.get(StreamType.KLINES),
        trades_agg=tables.get(StreamType.TRADES),
        book_ticker_agg=tables.get(StreamType.BOOK_TICKER),
        depth_agg=tables.get(StreamType.DEPTH_L20),
        oi_agg=tables.get(StreamType.OPEN_INTEREST),
        mark_funding_agg=tables.get(StreamType.MARK_FUNDING),
        liquidations_agg=tables.get(StreamType.LIQUIDATIONS),
        symbol=args.symbol,
    )
    
    logger.info(f"Built final table: {final_table.num_rows} rows")
    
    # Add rolling features
    if args.features:
        final_table = add_rolling_features(final_table)
        logger.info(f"Added rolling features: {final_table.num_columns} columns")
    
    # Add labels (for training only!)
    if args.labels:
        final_table = add_labels(final_table)
        logger.info(f"Added labels: {final_table.num_columns} columns")
    
    # Write final table
    final_path = get_final_path(args.symbol, args.date)
    s3.write_parquet(final_table, final_path)
    
    logger.info(f"Wrote final table to {final_path}")
    log_table_info(final_table, "Final")


def cmd_validate(args):
    """Validate data quality."""
    setup_logging(level=args.log_level)
    
    config = get_config()
    s3 = S3Client(config.s3)
    
    if args.type == "final":
        # Validate final table
        final_path = get_final_path(args.symbol, args.date)
        files = s3.list_files(final_path)
        
        if not files:
            logger.error(f"No final table found at {final_path}")
            return
        
        table = s3.read_parquet(files[0])
        result = validate_final_table(table, args.symbol)
        
        print(f"\nValidation Result: {'PASSED' if result.passed else 'FAILED'}")
        print(f"Rows: {table.num_rows}")
        
        if result.warnings:
            print("\nWarnings:")
            for w in result.warnings:
                print(f"  - {w}")
        
        if result.errors:
            print("\nErrors:")
            for e in result.errors:
                print(f"  - {e}")
        
        print("\nMetrics:")
        for name, value in result.metrics.items():
            print(f"  {name}: {value:.4f}" if isinstance(value, float) else f"  {name}: {value}")
    
    elif args.type == "raw":
        # Validate raw files
        raw_path = get_raw_path(args.symbol, args.date)
        files = s3.list_files(raw_path)
        
        for f in files[:10]:  # Validate first 10 files
            table = s3.read_parquet(f)
            stream_type = infer_stream_type(f)
            result = validate_table(table, stream_type, args.symbol)
            
            print(f"\n{Path(f).name}: {'PASSED' if result.passed else 'FAILED'}")
            if result.warnings:
                for w in result.warnings:
                    print(f"  WARN: {w}")
            if result.errors:
                for e in result.errors:
                    print(f"  ERROR: {e}")


def cmd_read(args):
    """Read and display local parquet file."""
    setup_logging(level=args.log_level)
    
    from pathlib import Path
    
    s3 = S3Client()  # Local mode - no S3 needed
    path = args.path
    
    # Check if path exists
    if not Path(path).exists():
        logger.error(f"Path does not exist: {path}")
        return
    
    # Determine if file or directory
    if Path(path).is_file():
        # Single file
        logger.info(f"Reading file: {path}")
        table = s3.read_parquet(path)
    else:
        # Directory - read all parquet files
        logger.info(f"Reading directory: {path}")
        table = s3.read_parquet_dataset(path)
    
    if table.num_rows == 0:
        logger.warning("No data found")
        return
    
    # Log table info
    log_table_info(table, "Loaded")
    
    # Select columns if specified
    columns = None
    if args.columns:
        columns = [c.strip() for c in args.columns.split(",")]
        # Verify columns exist
        available = set(table.column_names)
        requested = set(columns)
        missing = requested - available
        if missing:
            logger.warning(f"Columns not found: {missing}")
            columns = list(available & requested)
            if not columns:
                logger.error("No valid columns specified")
                return
    
    # Display rows
    n_rows = min(args.rows, table.num_rows)
    df = table.slice(0, n_rows).to_pandas()
    
    if columns:
        df = df[columns]
    
    print(f"\n--- First {n_rows} rows ---")
    print(df.to_string())
    
    print(f"\n--- Schema ---")
    schema = table.schema
    for i, field in enumerate(schema):
        print(f"  {i}: {field.name} ({field.type})")


def cmd_run_date(args):
    """Run full pipeline for a single date."""
    setup_logging(level=args.log_level)
    
    logger.info(f"Running full pipeline for {args.date}")
    
    # Aggregate all streams
    class AggregateArgs:
        symbol = args.symbol
        date = args.date
        log_level = args.log_level
    
    cmd_aggregate_all(AggregateArgs())
    
    # Build final table
    class FinalArgs:
        symbol = args.symbol
        date = args.date
        features = args.features
        labels = args.labels
        log_level = args.log_level
    
    cmd_build_final(FinalArgs())
    
    logger.info(f"Pipeline complete for {args.date}")


def cmd_run_range(args):
    """Run pipeline for a date range."""
    setup_logging(level=args.log_level)
    
    dates = get_date_range(args.start_date, args.end_date)
    logger.info(f"Running pipeline for {len(dates)} dates: {dates[0]} to {dates[-1]}")
    
    for date in dates:
        logger.info(f"Processing {date}")
        
        class DateArgs:
            symbol = args.symbol
            date = date
            features = args.features
            labels = args.labels
            log_level = args.log_level
        
        try:
            cmd_run_date(DateArgs())
        except Exception as e:
            logger.error(f"Failed for {date}: {e}")
            continue
    
    logger.info("Range processing complete")


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Market Data ETL - Aggregate parquet data to ML-ready format"
    )
    parser.add_argument(
        "--config", "-c",
        type=Path,
        help="Path to config file",
    )
    parser.add_argument(
        "--log-level", "-l",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Log level",
    )
    parser.add_argument(
        "--symbol", "-s",
        default="BTCUSDT",
        help="Trading symbol",
    )
    
    subparsers = parser.add_subparsers(dest="command", help="Command to run")
    
    # inspect
    inspect_parser = subparsers.add_parser("inspect", help="Inspect raw data files")
    inspect_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    inspect_parser.add_argument("--preview", "-p", action="store_true", help="Preview data")
    inspect_parser.add_argument("--verbose", "-v", action="store_true", help="Verbose output")
    
    # normalize
    normalize_parser = subparsers.add_parser("normalize", help="Normalize raw data")
    normalize_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    
    # aggregate
    aggregate_parser = subparsers.add_parser("aggregate", help="Aggregate to 1-minute buckets")
    aggregate_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    aggregate_parser.add_argument("stream", help="Stream type (klines, trades, etc.)")
    
    # aggregate-all
    agg_all_parser = subparsers.add_parser("aggregate-all", help="Aggregate all streams")
    agg_all_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    
    # build-final
    final_parser = subparsers.add_parser("build-final", help="Build final ML table")
    final_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    final_parser.add_argument("--features", "-f", action="store_true", help="Add rolling features")
    final_parser.add_argument("--labels", action="store_true", help="Add labels (training only)")
    
    # validate
    validate_parser = subparsers.add_parser("validate", help="Validate data quality")
    validate_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    validate_parser.add_argument(
        "type",
        choices=["raw", "final"],
        help="Validation type",
    )
    
    # read (new command for local parquet files)
    read_parser = subparsers.add_parser("read", help="Read and display local parquet file")
    read_parser.add_argument("path", help="Path to parquet file or directory")
    read_parser.add_argument("--columns", "-c", help="Comma-separated columns to display")
    read_parser.add_argument("--rows", "-r", type=int, default=10, help="Number of rows to display")
    read_parser.add_argument("--head", action="store_true", help="Show only first N rows (default)")
    
    # gui
    subparsers.add_parser("gui", help="Launch GUI")
    
    # run-date
    run_date_parser = subparsers.add_parser("run-date", help="Run full pipeline for date")
    run_date_parser.add_argument("date", help="Date (YYYY-MM-DD)")
    run_date_parser.add_argument("--features", "-f", action="store_true", help="Add rolling features")
    run_date_parser.add_argument("--labels", action="store_true", help="Add labels")
    
    # run-range
    run_range_parser = subparsers.add_parser("run-range", help="Run pipeline for date range")
    run_range_parser.add_argument("start_date", help="Start date (YYYY-MM-DD)")
    run_range_parser.add_argument("end_date", help="End date (YYYY-MM-DD)")
    run_range_parser.add_argument("--features", "-f", action="store_true", help="Add rolling features")
    run_range_parser.add_argument("--labels", action="store_true", help="Add labels")
    
    args = parser.parse_args()
    
    # Load config
    if args.config:
        load_config(args.config)
    else:
        load_config()
    
    # Dispatch command
    if args.command == "inspect":
        cmd_inspect(args)
    elif args.command == "normalize":
        cmd_normalize(args)
    elif args.command == "aggregate":
        cmd_aggregate(args)
    elif args.command == "aggregate-all":
        cmd_aggregate_all(args)
    elif args.command == "build-final":
        cmd_build_final(args)
    elif args.command == "validate":
        cmd_validate(args)
    elif args.command == "read":
        cmd_read(args)
    elif args.command == "gui":
        from gui import run_gui
        run_gui()
    elif args.command == "run-date":
        cmd_run_date(args)
    elif args.command == "run-range":
        cmd_run_range(args)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    import sys
    
    # If no arguments, launch GUI
    if len(sys.argv) == 1:
        from gui import run_gui
        run_gui()
    else:
        main()