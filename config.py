"""Market Data ETL - Configuration Module."""

from pathlib import Path
from typing import Optional

import yaml
from pydantic import BaseModel, Field


class S3Config(BaseModel):
    """S3 storage configuration."""
    endpoint: str = "c1.nl.fornex.io"
    bucket: str = "662-264-559c5accdd-main"
    use_ssl: bool = True
    url_style: str = "path"  # path or virtual


class PathsConfig(BaseModel):
    """S3 path prefixes."""
    raw_prefix: str = "raw"
    normalized_prefix: str = "normalized"
    agg_prefix: str = "agg_1m"
    final_prefix: str = "final"


class DatasetConfig(BaseModel):
    """Dataset configuration."""
    symbols: list[str] = Field(default_factory=lambda: ["BTCUSDT"])
    base_timeframe: str = "1m"
    forward_windows: list[int] = Field(default_factory=lambda: [5, 15, 30])
    fee: float = 0.0004
    alphas: list[float] = Field(default_factory=lambda: [0.0005, 0.0010, 0.0020])


class ForwardFillConfig(BaseModel):
    """Forward fill limits in minutes."""
    open_interest_max_minutes: int = 5
    mark_funding_max_minutes: int = 5
    book_ticker_max_minutes: int = 1
    depth_l20_max_minutes: int = 1


class ProcessingConfig(BaseModel):
    """Processing configuration."""
    overwrite_partitions: bool = False
    max_workers: int = 4
    write_compression: str = "zstd"
    row_group_size: int = 1_000_000


class Config(BaseModel):
    """Main configuration."""
    s3: S3Config = Field(default_factory=S3Config)
    paths: PathsConfig = Field(default_factory=PathsConfig)
    dataset: DatasetConfig = Field(default_factory=DatasetConfig)
    forward_fill: ForwardFillConfig = Field(default_factory=ForwardFillConfig)
    processing: ProcessingConfig = Field(default_factory=ProcessingConfig)

    @classmethod
    def from_yaml(cls, path: Path) -> "Config":
        """Load configuration from YAML file."""
        with open(path, "r") as f:
            data = yaml.safe_load(f)
        return cls(**data)

    @classmethod
    def from_env(cls) -> "Config":
        """Load configuration from environment variables."""
        import os
        
        s3_endpoint = os.environ.get("S3_ENDPOINT", "c1.nl.fornex.io")
        s3_bucket = os.environ.get("S3_BUCKET", "662-264-559c5accdd-main")
        s3_access_key = os.environ.get("S3_ACCESS_KEY", "")
        s3_secret_key = os.environ.get("S3_SECRET_KEY", "")
        
        return cls()


# Global config instance
_config: Optional[Config] = None


def get_config() -> Config:
    """Get global configuration instance."""
    global _config
    if _config is None:
        _config = Config.from_env()
    return _config


def set_config(config: Config) -> None:
    """Set global configuration instance."""
    global _config
    _config = config


def load_config(path: Optional[Path] = None) -> Config:
    """Load configuration from file or environment.
    
    Args:
        path: Optional path to YAML config file
        
    Returns:
        Loaded configuration
    """
    global _config
    
    if path is not None:
        _config = Config.from_yaml(path)
    else:
        # Try default locations
        default_paths = [
            Path("config.yaml"),
            Path("config.yml"),
            Path("~/.config/marketdata_etl/config.yaml"),
        ]
        
        for p in default_paths:
            if p.exists():
                _config = Config.from_yaml(p)
                break
        else:
            # Use environment/defaults
            _config = Config.from_env()
    
    return _config