"""Simple GUI for Market Data ETL."""

import os
import sys
import threading
from pathlib import Path
from datetime import datetime, timedelta
from typing import Optional, List

import tkinter as tk
from tkinter import ttk, filedialog, messagebox, scrolledtext

import pyarrow as pa

from s3_client import S3Client
from config import get_config, load_config
from schemas import StreamType
from builders.final_1m import build_final_table
from builders.rolling_features import add_rolling_features
from builders.labels import add_labels
from aggregators import get_aggregator
from paths import (
    get_raw_path, get_normalized_path, get_agg_1m_path, get_final_path
)
from utils.time import get_date_range
from utils.logging import setup_logging, get_logger
from validation.quality_checks import validate_final_table


class LogTextHandler:
    """Redirect logging to GUI text widget."""
    
    def __init__(self, text_widget: scrolledtext.ScrolledText):
        self.text = text_widget
        self.buffer = []
    
    def write(self, message: str):
        self.buffer.append(message)
        # Keep last 1000 lines
        if len(self.buffer) > 1000:
            self.buffer = self.buffer[-1000:]
        self._update_display()
    
    def _update_display(self):
        self.text.delete("1.0", tk.END)
        self.text.insert(tk.END, "".join(self.buffer))
        self.text.see(tk.END)
    
    def flush(self):
        pass


class ETLGUI:
    """Main GUI application."""
    
    def __init__(self, root: tk.Tk):
        self.root = root
        self.root.title("Market Data ETL")
        self.root.geometry("900x700")
        
        # Initialize S3 client
        self.s3: Optional[S3Client] = None
        
        # Current settings
        self.symbol = tk.StringVar(value="BTCUSDT")
        self.date = tk.StringVar(value=datetime.now().strftime("%Y-%m-%d"))
        self.log_level = tk.StringVar(value="INFO")
        
        self._setup_ui()
        self._init_s3_client()
    
    def _setup_ui(self):
        """Setup UI components."""
        # Main frame
        main_frame = ttk.Frame(self.root, padding="10")
        main_frame.grid(row=0, column=0, sticky="wens")
        
        # Configure grid weights
        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(0, weight=1)
        main_frame.columnconfigure(0, weight=1)
        main_frame.rowconfigure(3, weight=1)
        
        # === Settings Section ===
        settings_frame = ttk.LabelFrame(main_frame, text="Settings", padding="10")
        settings_frame.grid(row=0, column=0, sticky="we", pady=(0, 10))
        settings_frame.columnconfigure(1, weight=1)
        
        # Symbol
        ttk.Label(settings_frame, text="Symbol:").grid(row=0, column=0, sticky=tk.W, padx=5)
        symbol_entry = ttk.Entry(settings_frame, textvariable=self.symbol, width=15)
        symbol_entry.grid(row=0, column=1, sticky=tk.W, padx=5)
        
        # Date
        ttk.Label(settings_frame, text="Date:").grid(row=0, column=2, sticky=tk.W, padx=5)
        date_entry = ttk.Entry(settings_frame, textvariable=self.date, width=15)
        date_entry.grid(row=0, column=3, sticky=tk.W, padx=5)
        
        # Log level
        ttk.Label(settings_frame, text="Log Level:").grid(row=0, column=4, sticky=tk.W, padx=5)
        log_combo = ttk.Combobox(
            settings_frame, textvariable=self.log_level,
            values=["DEBUG", "INFO", "WARNING", "ERROR"],
            width=10, state="readonly"
        )
        log_combo.grid(row=0, column=5, sticky=tk.W, padx=5)
        
        # === Actions Section ===
        actions_frame = ttk.LabelFrame(main_frame, text="Actions", padding="10")
        actions_frame.grid(row=1, column=0, sticky="we", pady=(0, 10))
        
        # Row 1: File operations
        ttk.Button(
            actions_frame, text="📂 Open Parquet File",
            command=self._open_file
        ).grid(row=0, column=0, padx=5, pady=5)
        
        ttk.Button(
            actions_frame, text="📁 Open Directory",
            command=self._open_directory
        ).grid(row=0, column=1, padx=5, pady=5)
        
        # Row 2: Pipeline commands
        ttk.Button(
            actions_frame, text="🔍 Inspect",
            command=self._cmd_inspect
        ).grid(row=1, column=0, padx=5, pady=5)
        
        ttk.Button(
            actions_frame, text="⚙️ Aggregate All",
            command=self._cmd_aggregate_all
        ).grid(row=1, column=1, padx=5, pady=5)
        
        ttk.Button(
            actions_frame, text="🏗️ Build Final",
            command=self._cmd_build_final
        ).grid(row=1, column=2, padx=5, pady=5)
        
        # Row 3: Additional options
        ttk.Button(
            actions_frame, text="📊 Add Features",
            command=self._add_features
        ).grid(row=2, column=0, padx=5, pady=5)
        
        ttk.Button(
            actions_frame, text="🏷️ Add Labels",
            command=self._add_labels
        ).grid(row=2, column=1, padx=5, pady=5)
        
        ttk.Button(
            actions_frame, text="✅ Validate",
            command=self._cmd_validate
        ).grid(row=2, column=2, padx=5, pady=5)
        
        # Row 4: Range operations
        ttk.Button(
            actions_frame, text="📅 Run Date Range",
            command=self._run_range
        ).grid(row=3, column=0, padx=5, pady=5)
        
        # === Log Section ===
        log_frame = ttk.LabelFrame(main_frame, text="Log Output", padding="10")
        log_frame.grid(row=3, column=0, sticky="wens", pady=(0, 10))
        log_frame.columnconfigure(0, weight=1)
        log_frame.rowconfigure(0, weight=1)
        
        self.log_text = scrolledtext.ScrolledText(
            log_frame, height=20, width=80,
            font=("Consolas", 9)
        )
        self.log_text.grid(row=0, column=0, sticky="wens")
        
        # === Status Bar ===
        self.status_var = tk.StringVar(value="Ready")
        status_bar = ttk.Label(main_frame, textvariable=self.status_var, relief=tk.SUNKEN)
        status_bar.grid(row=4, column=0, sticky="we")
    
    def _init_s3_client(self):
        """Initialize S3 client."""
        self.s3 = None
        try:
            load_config()
            self.s3 = S3Client()
            self._log("S3 client initialized")
        except Exception as e:
            self._log(f"Warning: S3 client init failed: {e}")
            # Still allow local file operations
    
    def _log(self, message: str):
        """Add message to log."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.log_text.insert(tk.END, f"[{timestamp}] {message}\n")
        self.log_text.see(tk.END)
    
    def _run_in_thread(self, func, *args):
        """Run function in background thread."""
        def worker():
            try:
                func(*args)
            except Exception as e:
                self.root.after(0, lambda: self._log(f"Error: {e}"))
            finally:
                self.root.after(0, lambda: self.status_var.set("Ready"))
        
        self.status_var.set("Running...")
        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
    
    def _open_file(self):
        """Open parquet file dialog."""
        path = filedialog.askopenfilename(
            title="Select Parquet File",
            filetypes=[("Parquet files", "*.parquet"), ("All files", "*.*")]
        )
        if path:
            self._run_in_thread(self._read_parquet_file, path)
    
    def _open_directory(self):
        """Open directory dialog."""
        path = filedialog.askdirectory(title="Select Directory with Parquet Files")
        if path:
            self._run_in_thread(self._read_parquet_dir, path)
    
    def _read_parquet_file(self, path: str):
        """Read and display parquet file."""
        self._log(f"Reading file: {path}")
        
        try:
            if self.s3 is not None:
                table = self.s3.read_parquet(path)
            else:
                table = pa.parquet.read_table(path)
            self._log(f"Loaded: {table.num_rows} rows, {table.num_columns} columns")
            self._log(f"Columns: {table.column_names}")
            
            # Show first few rows
            df = table.slice(0, 5).to_pandas()
            self._log("\nFirst 5 rows:")
            self._log(df.to_string())
            
        except Exception as e:
            self._log(f"Error reading file: {e}")
    
    def _read_parquet_dir(self, path: str):
        """Read and display parquet directory."""
        self._log(f"Reading directory: {path}")
        
        try:
            if self.s3 is not None:
                table = self.s3.read_parquet_dataset(path)
            else:
                table = pa.parquet.read_table(path)
            self._log(f"Loaded: {table.num_rows} rows, {table.num_columns} columns")
            self._log(f"Columns: {table.column_names}")
            
        except Exception as e:
            self._log(f"Error reading directory: {e}")
    
    def _cmd_inspect(self):
        """Run inspect command."""
        self._run_in_thread(self._inspect_data)
    
    def _inspect_data(self):
        """Inspect raw data files."""
        symbol = self.symbol.get()
        date = self.date.get()
        
        self._log(f"Inspecting {symbol} on {date}")
        
        # List all stream types
        for stream_type in StreamType:
            raw_path = get_raw_path(stream_type.value, symbol, date)
            files = self._list_files(raw_path)
            if files:
                self._log(f"  {stream_type.value}: {len(files)} files")
    
    def _list_files(self, prefix: str) -> List[str]:
        """List files using S3 client or local filesystem."""
        if self.s3 is not None:
            return self.s3.list_files(prefix)
        else:
            # Local file system
            path = Path(prefix)
            if path.is_dir():
                return [str(f) for f in path.glob("*.parquet")]
            return []
    
    def _read_parquet(self, path: str):
        """Read parquet file using S3 client or pyarrow."""
        if self.s3 is not None:
            return self.s3.read_parquet(path)
        else:
            return pa.parquet.read_table(path)
    
    def _write_parquet(self, table, path: str, overwrite: bool = True):
        """Write parquet file using S3 client or pyarrow."""
        if self.s3 is not None:
            self.s3.write_parquet(table, path, overwrite=overwrite)
        else:
            # Local file system
            path_obj = Path(path)
            path_obj.parent.mkdir(parents=True, exist_ok=True)
            pa.parquet.write_table(table, path, compression='snappy')
    
    def _cmd_aggregate_all(self):
        """Run aggregate all command."""
        self._run_in_thread(self._aggregate_all)
    
    def _aggregate_all(self):
        """Aggregate all streams."""
        symbol = self.symbol.get()
        date = self.date.get()
        
        self._log(f"Aggregating all streams for {symbol} on {date}")
        
        for stream_type in StreamType:
            
            try:
                norm_path = get_normalized_path(stream_type.value, symbol, date)
                files = self._list_files(norm_path)
                
                if not files:
                    self._log(f"  {stream_type.value}: No normalized files, skipping")
                    continue
                
                # Read and combine
                tables = [self._read_parquet(f) for f in files]
                combined = pa.concat_tables(tables)
                self._log(f"  {stream_type.value}: {combined.num_rows} rows")
                
                # Aggregate
                aggregator = get_aggregator(stream_type)
                agg_table = aggregator(combined, symbol)
                
                # Write
                agg_path = get_agg_1m_path(stream_type.value, symbol, date)
                self._write_parquet(agg_table, agg_path, overwrite=True)
                self._log(f"  {stream_type.value}: Wrote {agg_table.num_rows} rows")
                
            except Exception as e:
                self._log(f"  {stream_type.value}: Error - {e}")
        
        self._log("Aggregation complete")
    
    def _cmd_build_final(self):
        """Run build final command."""
        self._run_in_thread(self._build_final)
    
    def _build_final(self):
        """Build final table."""
        symbol = self.symbol.get()
        date = self.date.get()
        
        self._log(f"Building final table for {symbol} on {date}")
        
        # Load all aggregated streams
        tables = {}
        for stream_type in StreamType:
            
            agg_path = get_agg_1m_path(stream_type.value, symbol, date)
            files = self._list_files(agg_path)
            
            if files:
                stream_tables = [self._read_parquet(f) for f in files]
                tables[stream_type] = pa.concat_tables(stream_tables)
                self._log(f"  Loaded {stream_type.value}: {tables[stream_type].num_rows} rows")
            else:
                tables[stream_type] = None
        
        # Build final table
        final_table = build_final_table(
            klines_agg=tables.get(StreamType.KLINES_1M),
            trades_agg=tables.get(StreamType.TRADES),
            book_ticker_agg=tables.get(StreamType.BOOK_TICKER),
            depth_agg=tables.get(StreamType.DEPTH_L20),
            oi_agg=tables.get(StreamType.OPEN_INTEREST),
            mark_funding_agg=tables.get(StreamType.MARK_FUNDING),
            liquidations_agg=tables.get(StreamType.LIQUIDATIONS),
            symbol=symbol,
        )
        
        self._log(f"Final table: {final_table.num_rows} rows, {final_table.num_columns} columns")
        
        # Write
        final_path = get_final_path(symbol, date)
        self._write_parquet(final_table, final_path, overwrite=True)
        self._log(f"Wrote final table to {final_path}")
    
    def _add_features(self):
        """Add rolling features to final table."""
        self._run_in_thread(self._add_rolling_features)
    
    def _add_rolling_features(self):
        """Add rolling features."""
        symbol = self.symbol.get()
        date = self.date.get()
        
        self._log(f"Adding rolling features to {symbol} on {date}")
        
        # Read final table
        final_path = get_final_path(symbol, date)
        files = self._list_files(final_path)
        
        if not files:
            self._log("No final table found")
            return
        
        table = self._read_parquet(files[0])
        self._log(f"Loaded: {table.num_rows} rows")
        
        # Add features
        table = add_rolling_features(table)
        self._log(f"Added features: {table.num_columns} columns")
        
        # Write back
        self._write_parquet(table, final_path, overwrite=True)
        self._log("Updated final table")
    
    def _add_labels(self):
        """Add labels to final table."""
        self._run_in_thread(self._add_label_data)
    
    def _add_label_data(self):
        """Add labels."""
        symbol = self.symbol.get()
        date = self.date.get()
        
        self._log(f"Adding labels to {symbol} on {date}")
        
        # Read final table
        final_path = get_final_path(symbol, date)
        files = self._list_files(final_path)
        
        if not files:
            self._log("No final table found")
            return
        
        table = self._read_parquet(files[0])
        
        # Add labels
        table = add_labels(table)
        self._log(f"Added labels: {table.num_columns} columns")
        
        # Write back
        self._write_parquet(table, final_path, overwrite=True)
        self._log("Updated final table with labels")
    
    def _cmd_validate(self):
        """Run validate command."""
        self._run_in_thread(self._validate_data)
    
    def _validate_data(self):
        """Validate final table."""
        symbol = self.symbol.get()
        date = self.date.get()
        
        self._log(f"Validating {symbol} on {date}")
        
        from validation.quality_checks import validate_final_table
        
        final_path = get_final_path(symbol, date)
        files = self._list_files(final_path)
        
        if not files:
            self._log("No final table found")
            return
        
        table = self._read_parquet(files[0])
        result = validate_final_table(table, symbol)
        
        self._log(f"Validation: {'PASSED' if result.passed else 'FAILED'}")
        self._log(f"Rows: {table.num_rows}")
        
        if result.warnings:
            self._log("Warnings:")
            for w in result.warnings:
                self._log(f"  - {w}")
        
        if result.errors:
            self._log("Errors:")
            for e in result.errors:
                self._log(f"  - {e}")
    
    def _run_range(self):
        """Run pipeline for date range."""
        # Simple dialog for date range
        dialog = tk.Toplevel(self.root)
        dialog.title("Run Date Range")
        dialog.geometry("300x200")
        
        ttk.Label(dialog, text="Start Date (YYYY-MM-DD):").pack(pady=5)
        start_var = tk.StringVar(value=self.date.get())
        ttk.Entry(dialog, textvariable=start_var).pack(pady=5)
        
        ttk.Label(dialog, text="End Date (YYYY-MM-DD):").pack(pady=5)
        end_var = tk.StringVar(value=self.date.get())
        ttk.Entry(dialog, textvariable=end_var).pack(pady=5)
        
        def run_range():
            self._run_in_thread(self._process_range, start_var.get(), end_var.get())
            dialog.destroy()
        
        ttk.Button(dialog, text="Run", command=run_range).pack(pady=10)
    
    def _process_range(self, start_date: str, end_date: str):
        """Process date range."""
        self._log(f"Processing range: {start_date} to {end_date}")
        
        dates = get_date_range(start_date, end_date)
        self._log(f"Processing {len(dates)} dates")
        
        for date in dates:
            self._log(f"Processing {date}")
            # For each date, run aggregate + build final
            # (simplified - just log for now)
        
        self._log("Range processing complete")


def run_gui():
    """Run the GUI application."""
    root = tk.Tk()
    app = ETLGUI(root)
    root.mainloop()


if __name__ == "__main__":
    run_gui()