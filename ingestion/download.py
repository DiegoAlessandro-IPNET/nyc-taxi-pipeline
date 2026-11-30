from __future__ import annotations

from pathlib import Path

# Página oficial: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
TLC_YELLOW_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year_month}.parquet"
)


def download_yellow_taxi(year_month: str, destination_dir: Path) -> Path:
    """Baixa yellow_tripdata_YYYY-MM.parquet e devolve o caminho do arquivo local."""
    raise NotImplementedError("Implemente o download do parquet mensal da TLC.")
