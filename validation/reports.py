"""Validation reports generator."""

from typing import Dict, List, Optional
import json
import logging
from datetime import datetime
from pathlib import Path

import pyarrow as pa

from .quality_checks import ValidationResult, validate_table, validate_final_table
from ..schemas import StreamType

logger = logging.getLogger(__name__)


class ValidationReport:
    """Validation report for a dataset."""
    
    def __init__(self, date: str, symbol: str):
        self.date = date
        self.symbol = symbol
        self.timestamp = datetime.utcnow().isoformat()
        self.results: Dict[str, ValidationResult] = {}
        self.summary: Dict[str, any] = {}
    
    def add_result(self, name: str, result: ValidationResult):
        self.results[name] = result
    
    def generate_summary(self):
        """Generate summary statistics."""
        total_checks = len(self.results)
        passed_checks = sum(1 for r in self.results.values() if r.passed)
        total_warnings = sum(len(r.warnings) for r in self.results.values())
        total_errors = sum(len(r.errors) for r in self.results.values())
        
        self.summary = {
            "date": self.date,
            "symbol": self.symbol,
            "timestamp": self.timestamp,
            "total_checks": total_checks,
            "passed_checks": passed_checks,
            "failed_checks": total_checks - passed_checks,
            "total_warnings": total_warnings,
            "total_errors": total_errors,
            "status": "PASSED" if total_errors == 0 else "FAILED",
        }
    
    def to_dict(self) -> dict:
        """Convert report to dictionary."""
        return {
            "summary": self.summary,
            "results": {
                name: {
                    "passed": r.passed,
                    "warnings": r.warnings,
                    "errors": r.errors,
                    "metrics": r.metrics,
                }
                for name, r in self.results.items()
            }
        }
    
    def to_json(self, indent: int = 2) -> str:
        """Convert report to JSON string."""
        return json.dumps(self.to_dict(), indent=indent)
    
    def print_summary(self):
        """Print summary to console."""
        print("\n" + "=" * 60)
        print(f"Validation Report: {self.date} | {self.symbol}")
        print("=" * 60)
        print(f"Status: {self.summary.get('status', 'N/A')}")
        print(f"Checks: {self.summary.get('passed_checks', 0)}/{self.summary.get('total_checks', 0)} passed")
        print(f"Warnings: {self.summary.get('total_warnings', 0)}")
        print(f"Errors: {self.summary.get('total_errors', 0)}")
        print("-" * 60)
        
        for name, result in self.results.items():
            status = "✓" if result.passed else "✗"
            print(f"  {status} {name}")
            for error in result.errors:
                print(f"    ERROR: {error}")
            for warning in result.warnings:
                print(f"    WARN: {warning}")
        
        print("=" * 60 + "\n")


def generate_validation_report(
    tables: Dict[str, pa.Table],
    date: str,
    symbol: str = "BTCUSDT",
) -> ValidationReport:
    """Generate validation report for tables.
    
    Args:
        tables: Dictionary of table name to table
        date: Date string
        symbol: Trading symbol
        
    Returns:
        Validation report
    """
    report = ValidationReport(date, symbol)
    
    for name, table in tables.items():
        if table is not None and table.num_rows > 0:
            result = validate_table(table, symbol=symbol)
            report.add_result(name, result)
    
    report.generate_summary()
    return report


def generate_final_table_report(
    table: pa.Table,
    date: str,
    symbol: str = "BTCUSDT",
) -> ValidationReport:
    """Generate validation report for final table.
    
    Args:
        table: Final table
        date: Date string
        symbol: Trading symbol
        
    Returns:
        Validation report
    """
    report = ValidationReport(date, symbol)
    
    result = validate_final_table(table, symbol=symbol)
    report.add_result("final_table", result)
    
    report.generate_summary()
    return report


def save_report(
    report: ValidationReport,
    output_path: Path,
    format: str = "json",
):
    """Save validation report to file.
    
    Args:
        report: Validation report
        output_path: Output file path
        format: Output format (json, txt)
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    if format == "json":
        with open(output_path, "w") as f:
            f.write(report.to_json())
    elif format == "txt":
        with open(output_path, "w") as f:
            f.write(report.to_text())
    else:
        raise ValueError(f"Unknown format: {format}")
    
    logger.info(f"Saved validation report to {output_path}")


def compare_reports(
    report1: ValidationReport,
    report2: ValidationReport,
) -> Dict[str, any]:
    """Compare two validation reports.
    
    Args:
        report1: First report
        report2: Second report
        
    Returns:
        Comparison dictionary
    """
    return {
        "date1": report1.date,
        "date2": report2.date,
        "status_change": report1.summary.get("status") != report2.summary.get("status"),
        "warnings_diff": report2.summary.get("total_warnings", 0) - report1.summary.get("total_warnings", 0),
        "errors_diff": report2.summary.get("total_errors", 0) - report1.summary.get("total_errors", 0),
    }


def generate_coverage_report(
    stream_coverage: Dict[StreamType, float],
    date: str,
) -> str:
    """Generate coverage report as string.
    
    Args:
        stream_coverage: Dictionary of stream type to coverage (0-1)
        date: Date string
        
    Returns:
        Coverage report string
    """
    lines = [
        f"Data Coverage Report: {date}",
        "=" * 40,
    ]
    
    for stream_type, coverage in stream_coverage.items():
        pct = coverage * 100
        bar = "█" * int(pct / 5) + "░" * (20 - int(pct / 5))
        lines.append(f"{stream_type.value:20s} [{bar}] {pct:5.1f}%")
    
    lines.append("=" * 40)
    
    return "\n".join(lines)


def log_metrics(result: ValidationResult, prefix: str = ""):
    """Log validation metrics.
    
    Args:
        result: Validation result
        prefix: Log prefix
    """
    for name, value in result.metrics.items():
        logger.info(f"{prefix}{name}: {value:.4f}" if isinstance(value, float) else f"{prefix}{name}: {value}")