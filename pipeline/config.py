from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

REQUIRED_ENV = ("GCP_PROJECT", "GCS_BUCKET", "BQ_DATASET", "BQ_LOCATION")


@dataclass(frozen=True)
class Config:
    gcp_project: str
    gcs_bucket: str
    bq_dataset: str
    bq_location: str


def load_config() -> Config:
    load_dotenv()
    missing = [name for name in REQUIRED_ENV if not os.getenv(name)]
    if missing:
        joined = ", ".join(missing)
        raise RuntimeError(f"Variáveis de ambiente ausentes: {joined}")
    return Config(
        gcp_project=os.environ["GCP_PROJECT"],
        gcs_bucket=os.environ["GCS_BUCKET"],
        bq_dataset=os.environ["BQ_DATASET"],
        bq_location=os.environ["BQ_LOCATION"],
    )
