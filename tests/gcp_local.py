"""GCS e BigQuery locais, para rodar o `ingestion.main` inteiro sem GCP.

  - GCS: cada objeto é um arquivo numa pasta.
  - Load de Parquet: aceita só o que a tabela de conversões do BigQuery lista e recusa o
    resto, como a documentação ("Other combinations of Parquet types and converted types
    are not supported"). O BigQuery real pode aceitar mais do que isso; o pipeline não
    deve depender disso.
    https://docs.cloud.google.com/bigquery/docs/loading-data-cloud-storage-parquet#type_conversions
  - Consultas: o SQL gerado pelo pipeline, executado no DuckDB (motor_local).
"""

from __future__ import annotations

import csv
import json
import os
import shutil
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow.parquet as pq
from google.api_core.exceptions import BadRequest

from ingestion import main as ingestao
from ingestion.gold_sql import COLUNAS_GOLD, NOME_GOLD, TABELAS_CONSUMO
from ingestion.parametros_gold import valores_sql
from ingestion.silver_sql import COLUNAS_ORIGEM, ZONAS_SILVER
from tests.motor_local import MotorLocal

AMBIENTE = {
    "GCP_PROJECT_ID": "p",
    "GCS_BUCKET": "balde",
    "BQ_DATASET_BRONZE": "b",
    "BQ_DATASET_SILVER": "s",
    "BQ_DATASET_GOLD": "g",
    "BQ_LOCATION": "us-central1",
}

# (tipo físico, tipo lógico) -> tipo no BigQuery, da tabela "Type conversions" (sem DECIMAL e TIME,
# que a TLC não usa).
CONVERSOES_PARQUET = {
    ("BOOLEAN", "NONE"): "BOOL",
    ("INT32", "NONE"): "INT64",
    ("INT32", "INT"): "INT64",
    ("INT32", "DATE"): "DATE",
    ("INT64", "NONE"): "INT64",
    ("INT64", "INT"): "INT64",
    ("INT64", "TIMESTAMP"): "TIMESTAMP",
    ("INT96", "NONE"): "TIMESTAMP",
    ("FLOAT", "NONE"): "FLOAT64",
    ("DOUBLE", "NONE"): "FLOAT64",
    ("BYTE_ARRAY", "NONE"): "BYTES",
    ("BYTE_ARRAY", "STRING"): "STRING",
    ("FIXED_LEN_BYTE_ARRAY", "NONE"): "BYTES",
}
COMPRESSOES = {"UNCOMPRESSED", "SNAPPY", "GZIP", "ZSTD"}
TIPOS_DUCKDB = {"INT64": "BIGINT", "FLOAT64": "DOUBLE", "STRING": "VARCHAR", "BYTES": "BLOB",
                "BOOL": "BOOLEAN", "DATE": "DATE", "TIMESTAMP": "TIMESTAMP", "DATETIME": "TIMESTAMP"}


def tipos_do_load(arquivo: Path) -> dict[str, str]:
    """Coluna -> tipo BigQuery do load; BadRequest se o Parquet sair da tabela documentada."""
    metadados = pq.read_metadata(arquivo)
    tipos: dict[str, str] = {}
    for i in range(metadados.num_columns):
        coluna = metadados.schema.column(i)
        logico = coluna.logical_type.type
        tipo = CONVERSOES_PARQUET.get((coluna.physical_type, logico))
        if tipo is None or (logico == "TIMESTAMP" and "nanoseconds" in str(coluna.logical_type)):
            raise BadRequest(f"coluna {coluna.name}: {coluna.physical_type} + {coluna.logical_type} não é suportado")
        if coluna.name.lower() in (nome.lower() for nome in tipos):
            raise BadRequest(f"coluna repetida: {coluna.name}")
        tipos[coluna.name] = tipo
    for g in range(metadados.num_row_groups):
        for i in range(metadados.num_columns):
            if metadados.row_group(g).column(i).compression not in COMPRESSOES:
                raise BadRequest(f"compressão {metadados.row_group(g).column(i).compression} não é suportada")
    return tipos


class BlobLocal:
    def __init__(self, arquivo: Path):
        self.arquivo = arquivo

    def upload_from_filename(self, origem: str, **_: Any) -> None:
        self.arquivo.parent.mkdir(parents=True, exist_ok=True)
        self.arquivo.unlink(missing_ok=True)  # objeto novo: quem já tinha o antigo não muda
        shutil.copyfile(origem, self.arquivo)

    def delete(self, **_: Any) -> None:
        self.arquivo.unlink()


class GcsLocal:
    """storage.Client que grava em `pasta`."""

    def __init__(self, pasta: Path):
        self.pasta = pasta
        self.tocados: list[str] = []  # caminho de cada objeto gravado ou apagado, em ordem

    def bucket(self, nome: str) -> SimpleNamespace:
        def blob(caminho: str, chunk_size: int | None = None) -> BlobLocal:
            self.tocados.append(caminho)
            return BlobLocal(self.pasta / nome / caminho)

        return SimpleNamespace(blob=blob)

    def objetos(self) -> list[str]:
        return sorted(str(a.relative_to(self.pasta / "balde")) for a in self.pasta.rglob("*") if a.is_file())


class _Job:
    def __init__(self, linhas: list[dict[str, Any]] | None = None, output_rows: int | None = None):
        self._linhas, self.output_rows, self.total_bytes_billed = linhas or [], output_rows, 0

    def result(self) -> list[dict[str, Any]]:
        return self._linhas


class BigQueryLocal:
    """bigquery.Client com as tabelas no DuckDB."""

    def __init__(self, gcs: GcsLocal, motor: MotorLocal, pasta_bronze: Path, versoes: dict[str, str]):
        self.gcs, self.motor, self.pasta_bronze, self.versoes = gcs, motor, pasta_bronze, versoes
        self.tipos_bronze: dict[str, dict[str, str]] = {}  # tabela -> coluna -> tipo
        self.catalogo: dict[date, dict[str, Any]] = {}
        self.logs: list[dict[str, Any]] = []
        self.uris: list[str] = []  # Parquet carregados
        pasta_bronze.mkdir(parents=True, exist_ok=True)
        colunas = ["mes_referencia DATE", *(f"{c.nome} {TIPOS_DUCKDB[c.tipo]}" for c in COLUNAS_ORIGEM)]
        colunas += [f"{lado}_{nome} VARCHAR" for lado, nome in ZONAS_SILVER]
        colunas += ["schema_version VARCHAR", "flag_qualidade VARCHAR", "carregado_em TIMESTAMPTZ"]
        motor.con.execute(f"CREATE TABLE p.s.yellow_trips ({', '.join(colunas)})")
        motor.montar_gold_completo()  # vazio, com o schema certo: a carga é a incremental

    # ------------------------------------------------ metadados

    def get_table(self, destino: str) -> SimpleNamespace:
        schema = [SimpleNamespace(name=c) for c in COLUNAS_GOLD] if destino.endswith(NOME_GOLD) else []
        labels = {"parametros": valores_sql()["gold_parametros"]}
        return SimpleNamespace(expires=None, schema=schema, labels=labels)

    # ------------------------------------------------ loads

    def load_table_from_uri(self, uri: str, destino: str, job_config: Any, location: str) -> _Job:
        assert job_config.write_disposition == "WRITE_TRUNCATE"
        tabela = destino.rsplit(".", 1)[1]
        origem = self.gcs.pasta / uri.removeprefix("gs://")
        copia = self.pasta_bronze / f"{tabela}{origem.suffix}"  # a tabela não muda se o objeto sumir
        if job_config.source_format == "CSV":
            with origem.open(encoding="utf-8") as arquivo:
                linhas = list(csv.reader(arquivo))[1:]
            self.motor.con.execute(f"CREATE OR REPLACE TABLE p.b.{tabela} (LocationID BIGINT, Borough VARCHAR, Zone VARCHAR, service_zone VARCHAR)")
            self.motor.con.executemany(f"INSERT INTO p.b.{tabela} VALUES (?, ?, ?, ?)", linhas)
            return _Job(output_rows=len(linhas))
        self.uris.append(uri)
        tipos = tipos_do_load(origem)
        copia.unlink(missing_ok=True)
        os.link(origem, copia)
        selecao = ", ".join(f'CAST("{nome}" AS {TIPOS_DUCKDB[tipo]}) AS "{nome}"' for nome, tipo in tipos.items())
        self.motor.con.execute(f"CREATE OR REPLACE VIEW p.b.{tabela} AS SELECT {selecao} FROM read_parquet('{copia}')")
        self.tipos_bronze[tabela] = tipos
        [(linhas,)] = self.motor.con.execute(f"SELECT COUNT(*) FROM p.b.{tabela}").fetchall()
        return _Job(output_rows=linhas)

    def load_table_from_json(self, linhas: list[dict[str, Any]], destino: str, job_config: Any, location: str) -> _Job:
        self.logs.extend(linhas)
        return _Job()

    # ------------------------------------------------ consultas

    def query(self, sql: str, job_config: Any, location: str) -> _Job:
        assert job_config.maximum_bytes_billed
        if sql.startswith("MERGE"):
            for entrada in job_config.query_parameters[0].values:
                valores = entrada.struct_values
                self.catalogo[valores["mes_referencia"]] = {**valores, "colunas": json.loads(valores["colunas_json"])}
            return _Job()
        if "catalogo_schemas" in sql:
            return _Job([{"schema_hash": h, "schema_version": v} for h, v in self.versoes.items()])
        if "BEGIN TRANSACTION" in sql:
            self.motor.trocar(sql)
            return _Job()
        for tabela in TABELAS_CONSUMO:
            if f"CREATE OR REPLACE TABLE `p.g.{tabela}`" in sql:
                self.motor.criar(tabela, sql)
                return _Job()
        linhas = self.motor.rodar(sql)
        nomes = [d[0] for d in self.motor.con.description]
        return _Job([dict(zip(nomes, linha, strict=True)) for linha in linhas])


def montar_pipeline(monkeypatch: Any, pasta: Path, origem: Path, versoes: dict[str, str], banco: Path | None = None) -> BigQueryLocal:
    """Prepara o ambiente para `ingestion.main.main([...])` rodar com GCS, BigQuery e TLC locais.

    `origem` é a pasta com os arquivos da TLC; `banco`, o arquivo do DuckDB (padrão: em memória).
    """
    gcs = GcsLocal(pasta / "gcs")
    bq = BigQueryLocal(gcs, MotorLocal(pasta, banco), pasta / "bronze", versoes)
    for variavel, valor in AMBIENTE.items():
        monkeypatch.setenv(variavel, valor)
    monkeypatch.setattr(ingestao, "baixar", lambda url, destino: shutil.copyfile(origem / url.rsplit("/", 1)[1], destino))
    monkeypatch.setattr(ingestao.storage, "Client", lambda project: gcs)
    monkeypatch.setattr(ingestao.bigquery, "Client", lambda project, location: bq)
    return bq
