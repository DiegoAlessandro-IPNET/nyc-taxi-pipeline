"""Envio dos arquivos brutos para o Cloud Storage (zona de pouso `raw/`).

Cada mês vai sempre para o mesmo objeto, `raw/ano=AAAA/mes=MM/<arquivo>`; rodar de
novo sobrescreve (idempotente). A cópia de carga (ver copia_carga) fica em
`carga/ano=AAAA/mes=MM/<arquivo>` só durante o load. A biblioteca (google-cloud-storage 3) valida o envio
por checksum crc32c e repete falhas transitórias por padrão. Não precisa de
`storage.buckets.get`: só grava objetos.
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

from google.cloud import storage

from ingestion.meses import nome_arquivo

logger = logging.getLogger(__name__)

PREFIXO_RAW = "raw"
PREFIXO_CARGA = "carga"  # temporário: fora de raw/, que guarda só os arquivos da TLC
CAMINHO_ZONAS = f"{PREFIXO_RAW}/taxi_zone_lookup/taxi_zone_lookup.csv"
TIPOS_CONTEUDO = {".parquet": "application/vnd.apache.parquet", ".csv": "text/csv"}
# Sem chunk_size, o upload lê até 100 MiB do arquivo para a memória; no Cloud Run
# o /tmp já ocupa memória, então o pico dobraria. Precisa ser múltiplo de 256 KiB.
BLOCO_UPLOAD_BYTES = 8 * 1024 * 1024
TIMEOUT_UPLOAD_S = 300


def _caminho(prefixo: str, mes: date) -> str:
    return f"{prefixo}/ano={mes.year:04d}/mes={mes.month:02d}/{nome_arquivo(mes)}"


def caminho_raw(mes: date) -> str:
    """Caminho do Parquet do mês no bucket, ex.: 'raw/ano=2024/mes=01/yellow_tripdata_2024-01.parquet'."""
    return _caminho(PREFIXO_RAW, mes)


def caminho_carga(mes: date) -> str:
    """Caminho da cópia de carga do mês, apagada depois do load."""
    return _caminho(PREFIXO_CARGA, mes)


def uri_gcs(bucket: str, caminho: str) -> str:
    return f"gs://{bucket}/{caminho}"


def enviar(arquivo: Path, bucket: str, caminho: str, cliente: storage.Client) -> str:
    """Grava `arquivo` em gs://bucket/caminho (sobrescrevendo) e devolve a URI."""
    blob = cliente.bucket(bucket).blob(caminho, chunk_size=BLOCO_UPLOAD_BYTES)
    blob.upload_from_filename(
        str(arquivo), content_type=TIPOS_CONTEUDO[arquivo.suffix], timeout=TIMEOUT_UPLOAD_S
    )
    destino = uri_gcs(bucket, caminho)
    logger.info("enviado %s (%.1f MB)", destino, arquivo.stat().st_size / 1e6)
    return destino


def apagar(bucket: str, caminho: str, cliente: storage.Client) -> None:
    """Apaga gs://bucket/caminho."""
    cliente.bucket(bucket).blob(caminho).delete()
