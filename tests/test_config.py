import pytest

from pipeline.config import load_config


def test_load_config_reads_environment(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT", "project-lab")
    monkeypatch.setenv("GCS_BUCKET", "bucket-lab")
    monkeypatch.setenv("BQ_DATASET", "nyc_taxi")
    monkeypatch.setenv("BQ_LOCATION", "US")

    config = load_config()

    assert config.gcp_project == "project-lab"
    assert config.gcs_bucket == "bucket-lab"
    assert config.bq_dataset == "nyc_taxi"
    assert config.bq_location == "US"


def test_load_config_requires_variables(monkeypatch):
    for name in ("GCP_PROJECT", "GCS_BUCKET", "BQ_DATASET", "BQ_LOCATION"):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(RuntimeError, match="GCP_PROJECT"):
        load_config()
