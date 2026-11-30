from __future__ import annotations

from pathlib import Path

from pipeline.config import Config

RAW_TABLE = "raw_yellow_trips"


def load_raw_from_gcs(gcs_uri: str, config: Config) -> None:
    """Carrega o parquet de gs:// na tabela `{dataset}.raw_yellow_trips`."""
    raise NotImplementedError("Implemente a carga do arquivo bruto no BigQuery.")


def run_transformations(config: Config, sql_dir: Path) -> None:
    """Executa, em ordem, os arquivos .sql de staging e mart."""
    raise NotImplementedError("Implemente a execução dos SQL em transformations/sql.")
