"""Carga no BigQuery: GCS -> bronze, catálogo de schemas, silver, log de execução e gold.

Cada etapa é idempotente:
  - zonas e bronze: load job com WRITE_TRUNCATE (rodar de novo substitui a tabela);
  - catálogo: MERGE por mes_referencia;
  - silver: DELETE da partição do mês + INSERT, numa transação (SQL de silver_sql.py);
  - gold: DELETE + INSERT só dos meses carregados, numa transação (SQL de gold_sql.py),
    ou CREATE OR REPLACE da tabela inteira;
  - consumo: CREATE OR REPLACE de cada tabela, lendo só o gold;
  - log: 1 linha nova por execução e mês (load job JSON com WRITE_APPEND, sem custo
    de consulta e sem buffer de streaming).
Toda consulta leva um teto de bytes faturados (maximum_bytes_billed): acima dele, o
BigQuery recusa a consulta sem cobrar.

As tabelas mensais do bronze nascem do load job (schema original), por isso a
expiração é removida logo depois da carga, e o mês falha se ela continuar lá.

Semear o catálogo do BigQuery com o CSV do passo 0 (uma vez, antes da 1ª carga),
para que as versões (v1, v2...) sejam as mesmas do CSV e dos docs:
    python -m ingestion.bigquery_load --semear-catalogo
Refazer só o gold de meses que já estão na silver (ex.: o gold falhou no fim da carga):
    python -m ingestion.bigquery_load --atualizar-gold 2022-01 [2022-02 ...]   # e o consumo
Refazer só as tabelas de consumo (lê só o gold):
    python -m ingestion.bigquery_load --atualizar-consumo
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Iterable, Sequence
from dataclasses import asdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ingestion.cli import arg_mes, configurar_logging
from ingestion.config import Config, ConfiguracaoInvalida
from ingestion.gcs import CAMINHO_ZONAS, caminho_raw, uri_gcs
from ingestion.gold_sql import (
    COLUNAS_GOLD,
    NOME_GOLD,
    TABELAS_CONSUMO,
    gerar_sql_incremental,
    separar_meses,
    sql_completo,
    sql_consumo,
)
from ingestion.log import ResultadoMes
from ingestion.meses import formatar_mes, tabela_bronze
from ingestion.parametros_gold import valores_sql as valores_parametros_gold
from ingestion.schema_catalog import ARQUIVO_CSV, PASTA_CATALOGO, EntradaCatalogo, carregar_csv
from ingestion.silver_sql import gerar_sql_contagem
from ingestion.sql import renderizar

logger = logging.getLogger(__name__)

GB = 1024**3
TETO_BYTES_PADRAO = 1 * GB
TETO_BYTES_SILVER = 5 * GB  # um mês de 2022 lê ~0,4 GB do bronze; 2011-01, ~2 GB
TETO_BYTES_GOLD = 10 * GB  # 2022 inteiro: ~3,7 GB; um mês: ~0,3 GB

TABELA_ZONAS = "taxi_zone_lookup"
TABELA_CATALOGO = "catalogo_schemas"
TABELA_LOG = "log_execucoes"


class ExpiracaoNaTabela(RuntimeError):
    """A tabela continuou com expirationTime depois de removido (modo sandbox?)."""


class CatalogoInconsistente(ValueError):
    """Um hash com duas versões, ou uma versão com dois hashes."""


class GoldIncompativel(RuntimeError):
    """O gold não existe, tem outro schema ou foi montado com outro período ou outra regra."""


def nome_tabela(config: Config, dataset: str, tabela: str) -> str:
    return f"{config.projeto}.{dataset}.{tabela}"


# ---------------------------------------------------------------- consultas


def executar(
    cliente: bigquery.Client,
    config: Config,
    sql: str,
    rotulo: str,
    *,
    teto_bytes: int = TETO_BYTES_PADRAO,
    parametros: Sequence[Any] = (),
) -> list[bigquery.Row]:
    """Roda um SQL com placeholders ${...} e devolve as linhas (vazio para DDL/DML)."""
    job_config = bigquery.QueryJobConfig(maximum_bytes_billed=teto_bytes, query_parameters=list(parametros))
    job = cliente.query(renderizar(sql, config.valores_sql()), job_config=job_config, location=config.localizacao)
    linhas = list(job.result())
    logger.info("%s: %.1f MB faturados", rotulo, (job.total_bytes_billed or 0) / 1e6)
    return linhas


# ---------------------------------------------------------------- bronze


def remover_expiracao(cliente: bigquery.Client, destino: str) -> None:
    """Tira o expirationTime da tabela e confere; levanta ExpiracaoNaTabela se não sair."""
    tabela = cliente.get_table(destino)
    if tabela.expires is None:
        return
    tabela.expires = None
    cliente.update_table(tabela, ["expires"])
    if cliente.get_table(destino).expires is not None:
        raise ExpiracaoNaTabela(
            f"{destino} continua com expiração: o projeto pode estar no modo sandbox (falar com o owner)"
        )


def carregar_zonas(cliente: bigquery.Client, config: Config) -> int:
    """CSV de zonas do GCS -> bronze.taxi_zone_lookup (WRITE_TRUNCATE, schema da própria tabela).

    Passar o schema da tabela criada pelo DDL mantém nomes, tipos e descrições.
    """
    destino = nome_tabela(config, config.dataset_bronze, TABELA_ZONAS)
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=cliente.get_table(destino).schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    job = cliente.load_table_from_uri(
        uri_gcs(config.bucket, CAMINHO_ZONAS), destino, job_config=job_config, location=config.localizacao
    )
    job.result()
    remover_expiracao(cliente, destino)
    logger.info("zonas: %s linhas em %s", job.output_rows, destino)
    return job.output_rows


def carregar_bronze(cliente: bigquery.Client, config: Config, mes: date) -> int:
    """Parquet do mês no GCS -> bronze.yellow_trips_AAAAMM, no schema original.

    WRITE_TRUNCATE: rodar de novo substitui a tabela (dados e schema). Devolve as linhas carregadas.
    """
    destino = nome_tabela(config, config.dataset_bronze, tabela_bronze(mes))
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
    )
    job = cliente.load_table_from_uri(
        uri_gcs(config.bucket, caminho_raw(mes)), destino, job_config=job_config, location=config.localizacao
    )
    job.result()
    remover_expiracao(cliente, destino)
    logger.info("%s: %s linhas em %s", formatar_mes(mes), job.output_rows, destino)
    return job.output_rows


# ---------------------------------------------------------------- catálogo

SQL_VERSOES = "SELECT DISTINCT schema_hash, schema_version FROM `${project}.${bronze}.catalogo_schemas`"

# As colunas vão como JSON (parâmetro escalar) e viram ARRAY<STRUCT<nome, tipo>> na ordem original.
SQL_MERGE_CATALOGO = """MERGE `${project}.${bronze}.catalogo_schemas` AS alvo
USING (
  SELECT
    e.mes_referencia, e.arquivo, e.linhas_arquivo, e.n_colunas, e.schema_hash, e.schema_version,
    ARRAY(
      SELECT AS STRUCT JSON_VALUE(c, '$$.nome') AS nome, JSON_VALUE(c, '$$.tipo') AS tipo
      FROM UNNEST(JSON_QUERY_ARRAY(e.colunas_json)) AS c WITH OFFSET AS posicao
      ORDER BY posicao
    ) AS colunas,
    e.catalogado_em
  FROM UNNEST(@entradas) AS e
) AS origem
ON alvo.mes_referencia = origem.mes_referencia
WHEN MATCHED THEN UPDATE SET
  arquivo = origem.arquivo, linhas_arquivo = origem.linhas_arquivo, n_colunas = origem.n_colunas,
  schema_hash = origem.schema_hash, schema_version = origem.schema_version,
  colunas = origem.colunas, catalogado_em = origem.catalogado_em
WHEN NOT MATCHED THEN INSERT
  (mes_referencia, arquivo, linhas_arquivo, n_colunas, schema_hash, schema_version, colunas, catalogado_em)
  VALUES (origem.mes_referencia, origem.arquivo, origem.linhas_arquivo, origem.n_colunas,
          origem.schema_hash, origem.schema_version, origem.colunas, origem.catalogado_em)
"""


def _mapa_de_versoes(pares: Iterable[tuple[str, str]]) -> dict[str, str]:
    """hash -> versão, recusando hash com duas versões ou versão com dois hashes."""
    por_hash: dict[str, str] = {}
    por_versao: dict[str, str] = {}
    for schema_hash, versao in pares:
        if por_hash.setdefault(schema_hash, versao) != versao:
            raise CatalogoInconsistente(f"hash {schema_hash[:8]} com versões {por_hash[schema_hash]} e {versao}")
        if por_versao.setdefault(versao, schema_hash) != schema_hash:
            raise CatalogoInconsistente(f"versão {versao} com hashes {por_versao[versao][:8]} e {schema_hash[:8]}")
    return por_hash


def versoes_conhecidas(cliente: bigquery.Client, config: Config) -> dict[str, str]:
    """hash -> versão já gravados em bronze.catalogo_schemas."""
    linhas = executar(cliente, config, SQL_VERSOES, "versões do catálogo")
    return _mapa_de_versoes((linha["schema_hash"], linha["schema_version"]) for linha in linhas)


def _parametro_entrada(entrada: EntradaCatalogo) -> bigquery.StructQueryParameter:
    colunas = [{"nome": c.nome, "tipo": c.tipo} for c in entrada.colunas]
    return bigquery.StructQueryParameter(
        None,
        bigquery.ScalarQueryParameter("mes_referencia", "DATE", entrada.mes_referencia),
        bigquery.ScalarQueryParameter("arquivo", "STRING", entrada.arquivo),
        bigquery.ScalarQueryParameter("linhas_arquivo", "INT64", entrada.linhas_arquivo),
        bigquery.ScalarQueryParameter("n_colunas", "INT64", entrada.n_colunas),
        bigquery.ScalarQueryParameter("schema_hash", "STRING", entrada.schema_hash),
        bigquery.ScalarQueryParameter("schema_version", "STRING", entrada.schema_version),
        bigquery.ScalarQueryParameter("colunas_json", "STRING", json.dumps(colunas, ensure_ascii=False)),
        bigquery.ScalarQueryParameter("catalogado_em", "TIMESTAMP", entrada.catalogado_em),
    )


def gravar_catalogo(cliente: bigquery.Client, config: Config, entradas: Sequence[EntradaCatalogo]) -> None:
    """MERGE das entradas em bronze.catalogo_schemas (um mês aparece uma vez só)."""
    meses = [e.mes_referencia for e in entradas]
    if len(set(meses)) != len(meses):
        raise ValueError("mês repetido nas entradas do catálogo")
    if not entradas:
        return
    parametro = bigquery.ArrayQueryParameter("entradas", "STRUCT", [_parametro_entrada(e) for e in entradas])
    rotulo = f"catálogo ({len(entradas)} mês)" if len(entradas) == 1 else f"catálogo ({len(entradas)} meses)"
    executar(cliente, config, SQL_MERGE_CATALOGO, rotulo, parametros=[parametro])


def semear_catalogo(cliente: bigquery.Client, config: Config, csv: Path) -> int:
    """Grava no BigQuery as entradas do CSV do catálogo, conferindo as versões já gravadas."""
    entradas = carregar_csv(csv)
    _mapa_de_versoes(
        [*versoes_conhecidas(cliente, config).items(), *((e.schema_hash, e.schema_version) for e in entradas)]
    )
    gravar_catalogo(cliente, config, entradas)
    return len(entradas)


# ---------------------------------------------------------------- silver e gold


def transformar_silver(cliente: bigquery.Client, config: Config, sql: str, mes: date) -> None:
    """Roda o SQL bronze -> silver do mês (gerado por silver_sql.gerar_sql_silver)."""
    executar(cliente, config, sql, f"silver {formatar_mes(mes)}", teto_bytes=TETO_BYTES_SILVER)


def contar_silver(cliente: bigquery.Client, config: Config, mes: date) -> tuple[int, int]:
    """(linhas_silver, linhas_descartadas) do mês."""
    [linha] = executar(cliente, config, gerar_sql_contagem(mes), f"contagem silver {formatar_mes(mes)}")
    return linha["linhas_silver"], linha["linhas_descartadas"]


def reconstruir_gold(cliente: bigquery.Client, config: Config) -> None:
    """CREATE OR REPLACE de gold.agg_corridas_dia (período e regra de ingestion/parametros_gold.py)."""
    executar(cliente, config, sql_completo(), "gold completo", teto_bytes=TETO_BYTES_GOLD)


def conferir_gold(cliente: bigquery.Client, config: Config) -> None:
    """Recusa a carga incremental num gold com que ela não combina (lê só metadados, sem custo).

    Trocar um mês num gold montado com outra regra, outro período ou outro schema deixaria
    meses com contas diferentes na mesma tabela.
    """
    destino = nome_tabela(config, config.dataset_gold, NOME_GOLD)
    refazer = "reconstrua com --gold-completo"
    try:
        tabela = cliente.get_table(destino)
    except NotFound as erro:
        raise GoldIncompativel(f"{destino} não existe: {refazer}") from erro
    colunas = tuple(campo.name for campo in tabela.schema)
    if colunas != COLUNAS_GOLD:
        diferentes = sorted(set(colunas) ^ set(COLUNAS_GOLD)) or "ordem diferente"
        raise GoldIncompativel(f"{destino} tem outro schema ({diferentes}): {refazer}")
    gravado, esperado = tabela.labels.get("parametros"), valores_parametros_gold()["gold_parametros"]
    if gravado != esperado:
        raise GoldIncompativel(
            f"{destino} foi montada com outro período ou outra regra (parametros={gravado}, esperado={esperado}): {refazer}"
        )


def atualizar_gold(cliente: bigquery.Client, config: Config, meses: Sequence[date]) -> list[date]:
    """Troca no gold só os meses dados (DELETE + INSERT, numa transação); devolve os atualizados.

    Meses fora do período do gold (ex.: demonstrações de drift) são pulados, com aviso no log.
    """
    dentro, fora = separar_meses(meses)
    if fora:
        logger.info("gold: fora do período, não entram: %s", ", ".join(map(formatar_mes, fora)))
    if not dentro:
        return []
    conferir_gold(cliente, config)
    rotulo = f"gold {', '.join(map(formatar_mes, dentro))}"
    executar(cliente, config, gerar_sql_incremental(dentro), rotulo, teto_bytes=TETO_BYTES_GOLD)
    return dentro


def atualizar_consumo(cliente: bigquery.Client, config: Config) -> None:
    """CREATE OR REPLACE das tabelas de consumo, lendo só o gold (~60 MB no total).

    Confere o gold antes: um gold parcial (--gold-mes) daria respostas parciais ao dashboard.
    Cada tabela é trocada de uma vez; se uma falhar, as seguintes ficam como estavam.
    """
    conferir_gold(cliente, config)
    for tabela in TABELAS_CONSUMO:
        executar(cliente, config, sql_consumo(tabela), f"consumo {tabela}")


# ---------------------------------------------------------------- log


def _valor_json(valor: Any) -> Any:
    if isinstance(valor, datetime):
        return valor.isoformat(sep=" ")
    if isinstance(valor, date):
        return valor.isoformat()
    if isinstance(valor, str):
        return str(valor)  # Status (StrEnum) vira texto puro
    return valor


def linha_log(resultado: ResultadoMes) -> dict[str, Any]:
    return {campo: _valor_json(valor) for campo, valor in asdict(resultado).items()}


def gravar_log(cliente: bigquery.Client, config: Config, resultado: ResultadoMes) -> None:
    """Acrescenta a linha do mês em bronze.log_execucoes."""
    destino = nome_tabela(config, config.dataset_bronze, TABELA_LOG)
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=cliente.get_table(destino).schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    cliente.load_table_from_json([linha_log(resultado)], destino, job_config=job_config, location=config.localizacao).result()


# ---------------------------------------------------------------- CLI


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ingestion.bigquery_load", description=__doc__.split("\n")[0])
    acao = parser.add_mutually_exclusive_group(required=True)
    acao.add_argument(
        "--semear-catalogo", action="store_true",
        help="grava no BigQuery as entradas do CSV do catálogo (MERGE; pode rodar de novo)",
    )
    acao.add_argument(
        "--atualizar-gold", type=arg_mes, nargs="+", metavar="AAAA-MM",
        help="refaz só estes meses do gold a partir da silver (DELETE + INSERT; pode rodar de novo) e o consumo",
    )
    acao.add_argument(
        "--atualizar-consumo", action="store_true", help="refaz as tabelas de consumo a partir do gold (CREATE OR REPLACE)"
    )
    parser.add_argument("--catalogo", type=Path, default=PASTA_CATALOGO / ARQUIVO_CSV, help="CSV do catálogo")
    args = parser.parse_args(argv)
    configurar_logging()
    try:
        config = Config.do_ambiente()
        cliente = bigquery.Client(project=config.projeto, location=config.localizacao)
        if args.atualizar_gold:
            atualizados = atualizar_gold(cliente, config, args.atualizar_gold)
            if not atualizados:
                raise ValueError("nenhum dos meses está no período do gold")
            logger.info("gold atualizado: %s", ", ".join(map(formatar_mes, atualizados)))
            atualizar_consumo(cliente, config)
        elif args.atualizar_consumo:
            atualizar_consumo(cliente, config)
        else:
            total = semear_catalogo(cliente, config, args.catalogo)
            logger.info("catálogo semeado: %d meses de %s", total, args.catalogo)
    except (ConfiguracaoInvalida, CatalogoInconsistente, GoldIncompativel, ValueError) as erro:
        logger.error("%s", erro)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
