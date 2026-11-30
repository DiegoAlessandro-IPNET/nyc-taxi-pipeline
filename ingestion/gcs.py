from __future__ import annotations

from pathlib import Path


def upload_raw_file(local_path: Path, bucket: str, object_name: str) -> str:
    """Envia o arquivo bruto ao Cloud Storage e devolve a URI gs://."""
    raise NotImplementedError("Implemente o upload do parquet para o Cloud Storage.")
