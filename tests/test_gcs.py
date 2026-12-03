"""Testes do envio ao GCS com um cliente falso (sem acesso ao GCP)."""

from datetime import date
from pathlib import Path

import pytest

from ingestion import gcs


class BlobFalso:
    def __init__(self, chunk_size: int | None):
        self.chunk_size = chunk_size
        self.envios: list[tuple[str, str]] = []

    def upload_from_filename(self, filename, content_type, timeout):
        assert Path(filename).exists()
        self.envios.append((filename, content_type))

    def delete(self):
        self.envios.clear()


class ClienteFalso:
    def __init__(self):
        self.blobs: dict[tuple[str, str], BlobFalso] = {}

    def bucket(self, nome_bucket):
        cliente = self

        class _Bucket:
            def blob(self, nome, chunk_size=None):
                return cliente.blobs.setdefault((nome_bucket, nome), BlobFalso(chunk_size))

        return _Bucket()


def test_caminho_raw():
    assert gcs.caminho_raw(date(2024, 1, 1)) == "raw/ano=2024/mes=01/yellow_tripdata_2024-01.parquet"


def test_copia_de_carga_fora_do_raw():
    assert gcs.caminho_carga(date(2019, 1, 1)) == "carga/ano=2019/mes=01/yellow_tripdata_2019-01.parquet"


def test_apagar(tmp_path):
    arquivo = tmp_path / "a.parquet"
    arquivo.write_bytes(b"abc")
    cliente = ClienteFalso()
    gcs.enviar(arquivo, "b", "carga/x.parquet", cliente)
    gcs.apagar("b", "carga/x.parquet", cliente)
    assert cliente.blobs[("b", "carga/x.parquet")].envios == []


@pytest.mark.parametrize(
    ("nome", "tipo"), [("a.parquet", "application/vnd.apache.parquet"), ("zonas.csv", "text/csv")]
)
def test_enviar_grava_no_caminho_com_tipo_pela_extensao(tmp_path, nome, tipo):
    arquivo = tmp_path / nome
    arquivo.write_bytes(b"abc")
    cliente = ClienteFalso()
    assert gcs.enviar(arquivo, "meu-bucket", "raw/x", cliente) == "gs://meu-bucket/raw/x"
    blob = cliente.blobs[("meu-bucket", "raw/x")]
    assert blob.envios == [(str(arquivo), tipo)]
    assert blob.chunk_size == gcs.BLOCO_UPLOAD_BYTES  # upload em blocos, sem ler 100 MiB para a memória


def test_bloco_de_upload_e_multiplo_de_256_kib():
    assert gcs.BLOCO_UPLOAD_BYTES % (256 * 1024) == 0


def test_enviar_de_novo_sobrescreve_o_mesmo_objeto(tmp_path):
    arquivo = tmp_path / "a.parquet"
    arquivo.write_bytes(b"abc")
    cliente = ClienteFalso()
    for _ in range(2):
        gcs.enviar(arquivo, "b", "raw/x.parquet", cliente)
    assert list(cliente.blobs) == [("b", "raw/x.parquet")]
    assert len(cliente.blobs[("b", "raw/x.parquet")].envios) == 2
