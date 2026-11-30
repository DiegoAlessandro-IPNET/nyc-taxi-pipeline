"""Gera o SQL bronze -> silver de um mês a partir do catálogo de schemas.

O schema-alvo está em transformations/ddl/silver/yellow_trips.sql (um teste garante
que o mapeamento abaixo bate com ele). Para cada mês:
  - colunas de origem são casadas pelo nome sem diferenciar maiúsculas
    (airport_fee / Airport_fee) e convertidas com SAFE_CAST para o tipo-alvo;
  - coluna ausente no mês (ou sem dados, tipo Arrow `null`) vira NULL;
  - coluna de origem fora do mapeamento é ignorada (fica registrada no catálogo);
  - DELETE da partição do mês + INSERT numa transação (rerun não duplica).

Uso (imprime o SQL do mês com os placeholders trocados pelas variáveis de ambiente):
    python -m ingestion.silver_sql --mes 2024-01 | bq query --use_legacy_sql=false --dry_run
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from ingestion.meses import formatar_mes, parse_mes, proximo_mes, tabela_bronze
from ingestion.schema_catalog import ARQUIVO_CSV, EntradaCatalogo, carregar_csv
from ingestion.sql import renderizar, valores_do_ambiente

logger = logging.getLogger(__name__)

TABELA_SILVER = "`${project}.${silver}.yellow_trips`"
TABELA_ZONAS = "`${project}.${bronze}.taxi_zone_lookup`"
TIPO_ARROW_SEM_DADOS = "null"


@dataclass(frozen=True)
class ColunaAlvo:
    nome: str  # nome na silver
    tipo: str  # tipo BigQuery na silver
    origem: str  # nome no Parquet da TLC (comparado sem diferenciar maiúsculas)


# Colunas vindas do Parquet, na ordem do DDL.
COLUNAS_ORIGEM: tuple[ColunaAlvo, ...] = (
    ColunaAlvo("vendor_id", "INT64", "VendorID"),
    ColunaAlvo("pickup_datetime", "DATETIME", "tpep_pickup_datetime"),
    ColunaAlvo("dropoff_datetime", "DATETIME", "tpep_dropoff_datetime"),
    ColunaAlvo("passenger_count", "INT64", "passenger_count"),
    ColunaAlvo("trip_distance", "FLOAT64", "trip_distance"),
    ColunaAlvo("ratecode_id", "INT64", "RatecodeID"),
    ColunaAlvo("store_and_fwd_flag", "STRING", "store_and_fwd_flag"),
    ColunaAlvo("pu_location_id", "INT64", "PULocationID"),
    ColunaAlvo("do_location_id", "INT64", "DOLocationID"),
    ColunaAlvo("payment_type", "INT64", "payment_type"),
    ColunaAlvo("fare_amount", "FLOAT64", "fare_amount"),
    ColunaAlvo("extra", "FLOAT64", "extra"),
    ColunaAlvo("mta_tax", "FLOAT64", "mta_tax"),
    ColunaAlvo("tip_amount", "FLOAT64", "tip_amount"),
    ColunaAlvo("tolls_amount", "FLOAT64", "tolls_amount"),
    ColunaAlvo("improvement_surcharge", "FLOAT64", "improvement_surcharge"),
    ColunaAlvo("total_amount", "FLOAT64", "total_amount"),
    ColunaAlvo("congestion_surcharge", "FLOAT64", "congestion_surcharge"),
    ColunaAlvo("airport_fee", "FLOAT64", "airport_fee"),
)

COLUNAS_VALOR = (
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee",
)

# Colunas de zona: (coluna silver, coluna do taxi_zone_lookup no bronze).
COLUNAS_ZONA = (("borough", "Borough"), ("zone", "Zone"), ("service_zone", "service_zone"))

# Ordem de colunas do INSERT (= ordem do DDL).
COLUNAS_SILVER: tuple[str, ...] = (
    "mes_referencia",
    *(c.nome for c in COLUNAS_ORIGEM),
    *(f"{lado}_{nome}" for lado in ("pu", "do") for nome, _ in COLUNAS_ZONA),
    "schema_version",
    "flag_qualidade",
    "carregado_em",
)


@dataclass(frozen=True)
class SqlSilver:
    mes: date
    sql: str  # com placeholders ${project}/${bronze}/${silver}
    ausentes: tuple[str, ...]  # colunas-alvo sem origem no mês (viram NULL)
    ignoradas: tuple[str, ...]  # colunas de origem fora do mapeamento


def _indice_origem(entrada: EntradaCatalogo) -> dict[str, tuple[str, str]]:
    """nome em minúsculas -> (nome original, tipo Arrow). Falha se dois nomes só diferirem na grafia."""
    indice: dict[str, tuple[str, str]] = {}
    for coluna in entrada.colunas:
        chave = coluna.nome.lower()
        if chave in indice:
            raise ValueError(
                f"{formatar_mes(entrada.mes_referencia)}: colunas {indice[chave][0]!r} e "
                f"{coluna.nome!r} só diferem na grafia"
            )
        indice[chave] = (coluna.nome, coluna.tipo)
    return indice


def _expressao(alvo: ColunaAlvo, indice: dict[str, tuple[str, str]]) -> str | None:
    """SAFE_CAST da coluna de origem, ou None se ela não existir (ou não tiver dados) no mês."""
    origem = indice.get(alvo.origem.lower())
    if origem is None or origem[1] == TIPO_ARROW_SEM_DADOS:
        return None
    return f"SAFE_CAST(`{origem[0]}` AS {alvo.tipo})"


def _flag_qualidade(mes: date) -> str:
    """CASE com o primeiro problema da linha, na ordem de avaliação documentada."""
    inicio = f"DATETIME '{mes.isoformat()} 00:00:00'"
    fim = f"DATETIME '{proximo_mes(mes).isoformat()} 00:00:00'"
    valores_negativos = " OR ".join(f"o.{c} < 0" for c in COLUNAS_VALOR)
    return f"""CASE
      WHEN o.pu_location_id IS NULL OR o.do_location_id IS NULL THEN 'SEM_LOCATION_ID'
      WHEN o.pickup_datetime IS NULL OR o.pickup_datetime < {inicio} OR o.pickup_datetime >= {fim} THEN 'FORA_DO_MES'
      WHEN o.dropoff_datetime IS NULL OR o.dropoff_datetime < o.pickup_datetime THEN 'DROPOFF_ANTES_PICKUP'
      WHEN o.trip_distance IS NULL OR o.trip_distance <= 0 THEN 'DISTANCIA_ZERO'
      WHEN {valores_negativos} THEN 'VALOR_NEGATIVO'
      ELSE 'OK'
    END"""


def gerar_sql_silver(entrada: EntradaCatalogo) -> SqlSilver:
    """SQL idempotente (DELETE da partição + INSERT, numa transação) para o mês da entrada."""
    mes = entrada.mes_referencia
    indice = _indice_origem(entrada)

    selecao, ausentes = [], []
    for alvo in COLUNAS_ORIGEM:
        expressao = _expressao(alvo, indice)
        if expressao is None:
            ausentes.append(alvo.nome)
            expressao = f"CAST(NULL AS {alvo.tipo})"
        selecao.append(f"{expressao} AS {alvo.nome}")
    mapeadas = {alvo.origem.lower() for alvo in COLUNAS_ORIGEM}
    ignoradas = tuple(nome for chave, (nome, _) in indice.items() if chave not in mapeadas)

    colunas_zona = [
        f"zona_{lado}.{silver} AS {lado}_{silver}" for lado in ("pu", "do") for silver, _ in COLUNAS_ZONA
    ]
    agregados_zona = ", ".join(f"ANY_VALUE({origem}) AS {silver}" for silver, origem in COLUNAS_ZONA)
    data_mes = f"DATE '{mes.isoformat()}'"
    virgula = ",\n        "

    sql = f"""-- Gerado por ingestion/silver_sql.py para {formatar_mes(mes)} (schema {entrada.schema_version}). Não editar à mão.
-- Colunas ausentes (NULL): {", ".join(ausentes) or "nenhuma"}
-- Colunas ignoradas: {", ".join(ignoradas) or "nenhuma"}
BEGIN
  BEGIN TRANSACTION;

  DELETE FROM {TABELA_SILVER}
  WHERE mes_referencia = {data_mes};

  INSERT INTO {TABELA_SILVER} (
    {", ".join(COLUNAS_SILVER)}
  )
  WITH
    origem AS (
      SELECT
        {virgula.join(selecao)}
      FROM `${{project}}.${{bronze}}.{tabela_bronze(mes)}`
    ),
    -- uma linha por LocationID: um ID repetido no CSV não pode duplicar corridas
    zonas AS (
      SELECT LocationID AS location_id, {agregados_zona}
      FROM {TABELA_ZONAS}
      GROUP BY LocationID
    )
  SELECT
    {data_mes} AS mes_referencia,
    {", ".join(f"o.{c.nome}" for c in COLUNAS_ORIGEM)},
    {", ".join(colunas_zona)},
    '{entrada.schema_version}' AS schema_version,
    {_flag_qualidade(mes)} AS flag_qualidade,
    CURRENT_TIMESTAMP() AS carregado_em
  FROM origem AS o
  LEFT JOIN zonas AS zona_pu ON zona_pu.location_id = o.pu_location_id
  LEFT JOIN zonas AS zona_do ON zona_do.location_id = o.do_location_id;

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
"""
    return SqlSilver(mes=mes, sql=sql, ausentes=tuple(ausentes), ignoradas=ignoradas)


def gerar_sql_contagem(mes: date) -> str:
    """Contagens do mês na silver para o log (linhas_silver e linhas_descartadas)."""
    return f"""SELECT
  COUNT(*) AS linhas_silver,
  COUNTIF(flag_qualidade != 'OK') AS linhas_descartadas
FROM {TABELA_SILVER}
WHERE mes_referencia = DATE '{mes.isoformat()}'
"""


# ---------------------------------------------------------------- CLI


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.silver_sql",
        description="Imprime o SQL bronze -> silver de um mês, gerado a partir do catálogo.",
    )
    parser.add_argument("--mes", type=parse_mes, required=True, help="mês (AAAA-MM)")
    parser.add_argument(
        "--catalogo", type=Path, default=Path("docs/schema") / ARQUIVO_CSV, help="CSV do catálogo"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s", stream=sys.stderr)
    entradas = {e.mes_referencia: e for e in carregar_csv(args.catalogo)}
    entrada = entradas.get(args.mes)
    if entrada is None:
        logger.error("%s não está em %s; rode o catálogo antes", formatar_mes(args.mes), args.catalogo)
        return 1
    gerado = gerar_sql_silver(entrada)
    if gerado.ausentes:
        logger.warning("colunas ausentes no mês (viram NULL): %s", ", ".join(gerado.ausentes))
    if gerado.ignoradas:
        logger.warning("colunas fora do mapeamento (ignoradas): %s", ", ".join(gerado.ignoradas))
    try:
        sys.stdout.write(renderizar(gerado.sql, valores_do_ambiente()))
    except ValueError as erro:
        logger.error("%s", erro)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
