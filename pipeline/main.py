from __future__ import annotations

import argparse
import logging
import re
import sys
from pathlib import Path

from ingestion.download import download_yellow_taxi
from ingestion.gcs import upload_raw_file
from pipeline.config import Config, load_config
from scheduling.window import previous_month
from transformations.bigquery import load_raw_from_gcs, run_transformations

MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
RAW_DIR = Path("data") / "raw"
SQL_DIR = Path("transformations") / "sql"
LOG = logging.getLogger(__name__)


def validate_month(month: str) -> str:
    if MONTH_PATTERN.fullmatch(month) is None:
        raise ValueError("O mês deve estar no formato YYYY-MM.")
    return month


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pipeline NYC Yellow Taxi")
    parser.add_argument(
        "--month",
        help="Mês TLC no formato YYYY-MM. Sem este argumento, a execução usa o mês anterior.",
    )
    return parser.parse_args(argv)


def resolve_month(month: str | None) -> str:
    if month is None:
        return validate_month(previous_month())
    return validate_month(month)


def run(month: str, config: Config) -> None:
    LOG.info("Iniciando pipeline do mês %s", month)
    local_file = download_yellow_taxi(month, RAW_DIR)
    object_name = f"raw/yellow/{local_file.name}"
    LOG.info("Enviando %s para gs://%s/%s", local_file, config.gcs_bucket, object_name)
    gcs_uri = upload_raw_file(local_file, config.gcs_bucket, object_name)
    LOG.info("Carregando %s no BigQuery", gcs_uri)
    load_raw_from_gcs(gcs_uri, config)
    LOG.info("Executando transformações em %s", SQL_DIR)
    run_transformations(config, SQL_DIR)
    LOG.info("Pipeline concluído")


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    config = load_config()
    run(resolve_month(args.month), config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
