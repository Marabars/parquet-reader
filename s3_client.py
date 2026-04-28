"""S3 Client Module - Handles S3-compatible storage operations."""

import os
from typing import Optional, List, Union
from pathlib import Path

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from pyarrow.fs import FileSystem, S3FileSystem

from .config import get_config, Config


class S3Client:
    """S3-compatible storage client."""
    
    def __init__(
        self,
        endpoint: Optional[str] = None,
        bucket: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        use_ssl: bool = True,
        config: Optional[Config] = None,
    ):
        """Initialize S3 client.
        
        Args:
            endpoint: S3 endpoint URL
            bucket: S3 bucket name
            access_key: S3 access key
            secret_key: S3 secret key
            use_ssl: Use SSL for connection
            config: Configuration object (alternative to passing individual params)
        """
        if config:
            self.config = config
        else:
            from .config import S3Config, PathsConfig, DatasetConfig, ForwardFillConfig, ProcessingConfig
            self.config = Config(
                s3=S3Config(
                    endpoint=endpoint or os.environ.get("S3_ENDPOINT", "c1.nl.fornex.io"),
                    bucket=bucket or os.environ.get("S3_BUCKET", "662-264-559c5accdd-main"),
                    use_ssl=use_ssl,
                ),
                paths=PathsConfig(),
                dataset=DatasetConfig(),
                forward_fill=ForwardFillConfig(),
                processing=ProcessingConfig(),
            )
        
        # Get credentials from environment if not provided
        self.access_key = access_key or os.environ.get("S3_ACCESS_KEY", "")
        self.secret_key = secret_key or os.environ.get("S3_SECRET_KEY", "")
        
        self._fs: Optional[FileSystem] = None
    
    @property
    def fs(self) -> FileSystem:
        """Get or create PyArrow filesystem."""
        if self._fs is None:
            self._fs = self._create_filesystem()
        return self._fs
    
    def _create_filesystem(self) -> FileSystem:
        """Create PyArrow S3 filesystem."""
        return pafs.S3FileSystem(
            endpoint_override=self.config.s3.endpoint,
            access_key=self.access_key,
            secret_key=self.secret_key,
            scheme="https" if self.config.s3.use_ssl else "http",
            path_prefix=self.config.s3.bucket if self.config.s3.url_style == "path" else "",
        )
    
    def list_files(
        self,
        prefix: str,
        pattern: str = "*.parquet",
    ) -> List[str]:
        """List parquet files in a prefix (S3 or local).
        
        Args:
            prefix: S3 or local prefix to search
            pattern: Glob pattern for matching files
            
        Returns:
            List of file paths
        """
        # Detect local vs S3 path
        if self._is_local_path(prefix):
            return self._list_local_files(prefix, pattern)
        
        full_prefix = f"{self.config.s3.bucket}/{prefix}" if self.config.s3.url_style == "path" else prefix
        
        try:
            files = self.fs.get_file_info(pafs.FileSelector(full_prefix, recursive=True))
            return [
                f.path for f in files 
                if f.type == pafs.FileType.File and f.path.endswith(".parquet")
            ]
        except Exception as e:
            # Return empty list if prefix doesn't exist
            return []
    
    def _list_local_files(
        self,
        prefix: str,
        pattern: str = "*.parquet",
    ) -> List[str]:
        """List parquet files in a local directory.
        
        Args:
            prefix: Local directory path
            pattern: Glob pattern for matching files
            
        Returns:
            List of file paths
        """
        from pathlib import Path
        
        p = Path(prefix)
        if not p.exists():
            return []
        
        # If it's a file, return it directly
        if p.is_file():
            return [str(p)] if p.suffix == ".parquet" else []
        
        # List all parquet files recursively
        files = list(p.rglob("*.parquet"))
        return [str(f) for f in files]
    
    def read_parquet(
        self,
        path: str,
        columns: Optional[List[str]] = None,
        filters: Optional[pa.compute.Expression] = None,
    ) -> pa.Table:
        """Read parquet file from S3 or local filesystem.
        
        Args:
            path: S3 or local path to parquet file
            columns: Columns to read (None = all)
            filters: PyArrow expression for filtering
            
        Returns:
            PyArrow table
        """
        # Detect local vs S3 path
        if self._is_local_path(path):
            return self._read_local_parquet(path, columns, filters)
        else:
            return pq.read_table(
                path,
                filesystem=self.fs,
                columns=columns,
                filters=filters,
            )
    
    def _is_local_path(self, path: str) -> bool:
        """Check if path is local (not S3)."""
        # Local paths: absolute Windows/Linux paths, or relative paths
        # S3 paths: contain bucket name or s3:// prefix
        if path.startswith("s3://"):
            return False
        if os.path.isabs(path):
            return True
        # Check if it looks like an S3 path (contains bucket)
        if "/" in path and not path.startswith("."):
            # Simple heuristic: if it doesn't contain S3-like patterns
            return True
        return False
    
    def _read_local_parquet(
        self,
        path: str,
        columns: Optional[List[str]] = None,
        filters: Optional[pa.compute.Expression] = None,
    ) -> pa.Table:
        """Read parquet file from local filesystem.
        
        Args:
            path: Local path to parquet file
            columns: Columns to read (None = all)
            filters: PyArrow expression for filtering
            
        Returns:
            PyArrow table
        """
        local_fs = pafs.LocalFileSystem()
        return pq.read_table(
            path,
            filesystem=local_fs,
            columns=columns,
            filters=filters,
        )
    
    def read_parquet_dataset(
        self,
        path: str,
        columns: Optional[List[str]] = None,
    ) -> pa.Table:
        """Read all parquet files in a directory as a single table (S3 or local).
        
        Args:
            path: S3 or local path to directory
            columns: Columns to read (None = all)
            
        Returns:
            Combined PyArrow table
        """
        # Use local filesystem for local paths
        if self._is_local_path(path):
            local_fs = pafs.LocalFileSystem()
            try:
                dataset = pq.ParquetDataset(
                    path,
                    filesystem=local_fs,
                    schema=pa.schema(columns) if columns else None,
                )
                return dataset.read(columns=columns)
            except Exception:
                pass
        
        try:
            # Try to read as dataset
            dataset = pq.ParquetDataset(
                path,
                filesystem=self.fs,
                schema=pa.schema(columns) if columns else None,
            )
            return dataset.read(columns=columns)
        except Exception:
            # Fallback to reading individual files
            files = self.list_files(path)
            if not files:
                return pa.table([])
            
            tables = []
            for f in files:
                try:
                    tables.append(self.read_parquet(f, columns=columns))
                except Exception:
                    continue
            
            if not tables:
                return pa.table([])
            
            return pa.concat_tables(tables)
    
    def write_parquet(
        self,
        table: pa.Table,
        path: str,
        compression: str = "zstd",
        row_group_size: int = 1_000_000,
        overwrite: bool = False,
    ) -> None:
        """Write parquet table to S3 or local filesystem.
        
        Args:
            table: PyArrow table to write
            path: S3 or local path for output file
            compression: Compression codec (zstd, snappy, etc.)
            row_group_size: Rows per row group
            overwrite: Whether to overwrite existing file
        """
        import os
        
        # Handle local vs S3 paths
        if self._is_local_path(path):
            self._write_local_parquet(table, path, compression, row_group_size, overwrite)
        else:
            self._write_s3_parquet(table, path, compression, row_group_size, overwrite)
    
    def _write_local_parquet(
        self,
        table: pa.Table,
        path: str,
        compression: str = "zstd",
        row_group_size: int = 1_000_000,
        overwrite: bool = False,
    ) -> None:
        """Write parquet table to local filesystem.
        
        Args:
            table: PyArrow table to write
            path: Local path for output file
            compression: Compression codec
            row_group_size: Rows per row group
            overwrite: Whether to overwrite existing file
        """
        import os
        
        # Check if file exists
        if not overwrite and os.path.exists(path):
            raise FileExistsError(f"File already exists: {path}")
        
        # Ensure parent directory exists
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        
        local_fs = pafs.LocalFileSystem()
        pq.write_table(
            table,
            path,
            filesystem=local_fs,
            compression=compression,
            row_group_size=row_group_size,
            use_dictionary=True,
            write_statistics=True,
        )
    
    def _write_s3_parquet(
        self,
        table: pa.Table,
        path: str,
        compression: str = "zstd",
        row_group_size: int = 1_000_000,
        overwrite: bool = False,
    ) -> None:
        """Write parquet table to S3.
        
        Args:
            table: PyArrow table to write
            path: S3 path for output file
            compression: Compression codec
            row_group_size: Rows per row group
            overwrite: Whether to overwrite existing file
        """
        import os
        
        # Check if file exists
        if not overwrite:
            try:
                file_info = self.fs.get_file_info(path)
                if file_info.type == pafs.FileType.File:
                    raise FileExistsError(f"File already exists: {path}")
            except Exception:
                pass  # File doesn't exist, we can write
        
        # Ensure parent directory exists
        parent = os.path.dirname(path)
        if parent:
            try:
                self.fs.create_dir(parent, recursive=True)
            except Exception:
                pass
        
        pq.write_table(
            table,
            path,
            filesystem=self.fs,
            compression=compression,
            row_group_size=row_group_size,
            use_dictionary=True,
            write_statistics=True,
        )
    
    def exists(self, path: str) -> bool:
        """Check if path exists (S3 or local).
        
        Args:
            path: S3 or local path to check
            
        Returns:
            True if path exists
        """
        import os
        
        if self._is_local_path(path):
            return os.path.exists(path)
        
        try:
            file_info = self.fs.get_file_info(path)
            return file_info.type != pafs.FileType.NotFound
        except Exception:
            return False
    
    def delete(self, path: str) -> None:
        """Delete file or directory (S3 or local).
        
        Args:
            path: S3 or local path to delete
        """
        import os
        
        if self._is_local_path(path):
            if os.path.isfile(path):
                os.remove(path)
            elif os.path.isdir(path):
                import shutil
                shutil.rmtree(path)
            return
        
        self.fs.delete_file(path)


# Global client instance
_client: Optional[S3Client] = None


def get_s3_client(config: Optional[Config] = None) -> S3Client:
    """Get global S3 client instance."""
    global _client
    if _client is None:
        _client = S3Client(config=config or get_config())
    return _client


def set_s3_client(client: S3Client) -> None:
    """Set global S3 client instance."""
    global _client
    _client = client