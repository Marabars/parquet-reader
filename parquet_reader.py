"""Local Parquet file reader with preview and export tools."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Optional

import pandas as pd
import tkinter as tk
from tkinter import filedialog, messagebox, ttk


DEFAULT_PREVIEW_ROWS = 1000


class ParquetReaderApp:
    """Small desktop reader for recurring Parquet inspection."""

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("Parquet Reader")
        self.root.geometry("1200x760")

        self.current_path: Optional[Path] = None
        self.full_df: Optional[pd.DataFrame] = None
        self.view_df: Optional[pd.DataFrame] = None
        self.preview_limit = tk.IntVar(value=DEFAULT_PREVIEW_ROWS)
        self.search_text = tk.StringVar()
        self.status_text = tk.StringVar(value="Ready")

        self._setup_ui()

    def _setup_ui(self) -> None:
        root_frame = ttk.Frame(self.root, padding=10)
        root_frame.grid(row=0, column=0, sticky="nsew")

        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(0, weight=1)
        root_frame.columnconfigure(0, weight=1)
        root_frame.rowconfigure(2, weight=1)

        toolbar = ttk.Frame(root_frame)
        toolbar.grid(row=0, column=0, sticky="ew", pady=(0, 8))

        ttk.Button(toolbar, text="Open File", command=self.open_file).grid(row=0, column=0, padx=(0, 6))
        ttk.Button(toolbar, text="Export Excel", command=self.export_excel).grid(row=0, column=1, padx=(0, 6))
        ttk.Button(toolbar, text="Export CSV", command=self.export_csv).grid(row=0, column=2, padx=(0, 16))

        ttk.Label(toolbar, text="Preview rows:").grid(row=0, column=3, padx=(0, 4))
        ttk.Spinbox(toolbar, from_=100, to=1_000_000, increment=100, textvariable=self.preview_limit, width=9).grid(
            row=0, column=4, padx=(0, 16)
        )

        ttk.Label(toolbar, text="Search:").grid(row=0, column=5, padx=(0, 4))
        search_entry = ttk.Entry(toolbar, textvariable=self.search_text, width=28)
        search_entry.grid(row=0, column=6, padx=(0, 6))
        search_entry.bind("<Return>", lambda _event: self.apply_filter())
        ttk.Button(toolbar, text="Apply", command=self.apply_filter).grid(row=0, column=7, padx=(0, 6))
        ttk.Button(toolbar, text="Clear", command=self.clear_filter).grid(row=0, column=8)

        info_frame = ttk.LabelFrame(root_frame, text="File Info", padding=8)
        info_frame.grid(row=1, column=0, sticky="ew", pady=(0, 8))
        info_frame.columnconfigure(0, weight=1)

        self.info_text = tk.Text(info_frame, height=5, wrap="none", font=("Consolas", 9))
        self.info_text.grid(row=0, column=0, sticky="ew")
        self.info_text.configure(state="disabled")

        table_frame = ttk.Frame(root_frame)
        table_frame.grid(row=2, column=0, sticky="nsew")
        table_frame.columnconfigure(0, weight=1)
        table_frame.rowconfigure(0, weight=1)

        self.tree = ttk.Treeview(table_frame, show="headings")
        self.tree.grid(row=0, column=0, sticky="nsew")

        yscroll = ttk.Scrollbar(table_frame, orient="vertical", command=self.tree.yview)
        yscroll.grid(row=0, column=1, sticky="ns")
        xscroll = ttk.Scrollbar(table_frame, orient="horizontal", command=self.tree.xview)
        xscroll.grid(row=1, column=0, sticky="ew")
        self.tree.configure(yscrollcommand=yscroll.set, xscrollcommand=xscroll.set)

        status_bar = ttk.Label(root_frame, textvariable=self.status_text, relief=tk.SUNKEN, anchor="w")
        status_bar.grid(row=3, column=0, sticky="ew", pady=(8, 0))

    def open_file(self) -> None:
        path = filedialog.askopenfilename(
            title="Open Parquet File",
            filetypes=[("Parquet files", "*.parquet"), ("All files", "*.*")],
        )
        if not path:
            return

        self.current_path = Path(path)
        self.status_text.set(f"Loading {self.current_path.name}...")
        self._run_background(self._load_file, self.current_path)

    def _load_file(self, path: Path) -> None:
        df = pd.read_parquet(path)
        self.root.after(0, lambda: self._set_dataframe(path, df))

    def _set_dataframe(self, path: Path, df: pd.DataFrame) -> None:
        self.full_df = df
        self.view_df = df
        self.search_text.set("")
        self._render_info(path, df)
        self._render_table(df)
        self.status_text.set(f"Loaded {path.name}: {len(df):,} rows, {len(df.columns):,} columns")

    def _render_info(self, path: Path, df: pd.DataFrame) -> None:
        lines = [
            f"File: {path}",
            f"Size: {path.stat().st_size:,} bytes",
            f"Shape: {len(df):,} rows x {len(df.columns):,} columns",
            "Columns: " + ", ".join(f"{name} ({dtype})" for name, dtype in df.dtypes.items()),
        ]

        self.info_text.configure(state="normal")
        self.info_text.delete("1.0", tk.END)
        self.info_text.insert(tk.END, "\n".join(lines))
        self.info_text.configure(state="disabled")

    def _render_table(self, df: pd.DataFrame) -> None:
        limit = max(1, int(self.preview_limit.get()))
        preview = df.head(limit)

        self.tree.delete(*self.tree.get_children())
        self.tree["columns"] = list(preview.columns)

        for column in preview.columns:
            width = min(max(len(str(column)) * 9, 90), 240)
            self.tree.heading(column, text=str(column), command=lambda c=column: self.sort_by(c))
            self.tree.column(column, width=width, minwidth=70, stretch=True)

        for row in preview.itertuples(index=False, name=None):
            values = [self._format_value(value) for value in row]
            self.tree.insert("", tk.END, values=values)

        shown = len(preview)
        total = len(df)
        suffix = "" if shown == total else f" (showing first {shown:,})"
        self.status_text.set(f"Rows: {total:,}{suffix}")

    def apply_filter(self) -> None:
        if self.full_df is None:
            return

        query = self.search_text.get().strip()
        if not query:
            self.clear_filter()
            return

        text_df = self.full_df.astype(str)
        mask = text_df.apply(lambda column: column.str.contains(query, case=False, na=False)).any(axis=1)
        self.view_df = self.full_df.loc[mask]
        self._render_table(self.view_df)
        self.status_text.set(f"Filtered: {len(self.view_df):,} of {len(self.full_df):,} rows")

    def clear_filter(self) -> None:
        if self.full_df is None:
            return

        self.search_text.set("")
        self.view_df = self.full_df
        self._render_table(self.view_df)

    def sort_by(self, column: str) -> None:
        if self.view_df is None:
            return

        try:
            self.view_df = self.view_df.sort_values(by=column, kind="stable")
            self._render_table(self.view_df)
        except Exception as exc:
            messagebox.showerror("Sort failed", str(exc))

    def export_excel(self) -> None:
        if self.view_df is None:
            messagebox.showinfo("Nothing to export", "Open a Parquet file first.")
            return

        default_name = self._default_export_name(".xlsx")
        path = filedialog.asksaveasfilename(
            title="Export Excel",
            defaultextension=".xlsx",
            initialfile=default_name,
            filetypes=[("Excel workbook", "*.xlsx")],
        )
        if path:
            self.status_text.set("Exporting Excel...")
            self._run_background(self._write_excel, Path(path), self.view_df.copy())

    def export_csv(self) -> None:
        if self.view_df is None:
            messagebox.showinfo("Nothing to export", "Open a Parquet file first.")
            return

        default_name = self._default_export_name(".csv")
        path = filedialog.asksaveasfilename(
            title="Export CSV",
            defaultextension=".csv",
            initialfile=default_name,
            filetypes=[("CSV file", "*.csv")],
        )
        if path:
            self.status_text.set("Exporting CSV...")
            self._run_background(self._write_csv, Path(path), self.view_df.copy())

    def _write_excel(self, path: Path, df: pd.DataFrame) -> None:
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            df.to_excel(writer, index=False, sheet_name="parquet")
            worksheet = writer.sheets["parquet"]
            worksheet.freeze_panes = "A2"
            for column_cells in worksheet.columns:
                header = str(column_cells[0].value)
                width = min(max(len(header) + 2, 12), 36)
                worksheet.column_dimensions[column_cells[0].column_letter].width = width
        self.root.after(0, lambda: self.status_text.set(f"Exported Excel: {path.name}"))

    def _write_csv(self, path: Path, df: pd.DataFrame) -> None:
        df.to_csv(path, index=False, encoding="utf-8-sig")
        self.root.after(0, lambda: self.status_text.set(f"Exported CSV: {path.name}"))

    def _default_export_name(self, suffix: str) -> str:
        if self.current_path is None:
            return f"parquet_export{suffix}"
        return f"{self.current_path.stem}{suffix}"

    def _run_background(self, func, *args) -> None:
        def worker() -> None:
            try:
                func(*args)
            except Exception as exc:
                self.root.after(0, lambda: self._show_error(exc))

        threading.Thread(target=worker, daemon=True).start()

    def _show_error(self, exc: Exception) -> None:
        self.status_text.set("Error")
        messagebox.showerror("Parquet Reader", str(exc))

    @staticmethod
    def _format_value(value) -> str:
        if pd.isna(value):
            return ""
        if isinstance(value, float):
            return f"{value:.10g}"
        return str(value)


def main() -> None:
    root = tk.Tk()
    ParquetReaderApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
