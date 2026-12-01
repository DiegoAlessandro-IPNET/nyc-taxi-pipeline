"""Gera o SQL bronze -> silver de um mês a partir do catálogo de schemas.

O schema-alvo está em transformations/ddl/silver/yellow_trips.sql (um teste garante
que o mapeamento abaixo bate com ele). A silver aceita o schema de qualquer mês de
2011-01 em diante. Para cada coluna de origem do mês:
  - o nome é normalizado (minúsculas, sem `_`) e procurado no dicionário SINONIMOS;
  - tipo conversível: SAFE_CAST para o tipo-alvo (valor inválido vira NULL);
  - coluna ausente ou vazia no mês (tipo Arrow `null`): NULL;
  - tipo que o BigQuery não converte (ex.: INT64 -> DATETIME): NULL + aviso;
  - coluna fora do dicionário (desconhecida): fica só no bronze + aviso;
  - duas colunas de origem na mesma coluna-alvo: erro (o mês falha, os outros seguem).
Os avisos vão para log_execucoes.avisos. O SQL apaga a partição do mês e insere de
novo numa transação (rerun não duplica).

Uso (imprime o SQL do mês com os placeholders trocados pelas variáveis de ambiente):
    python -m ingestion.silver_sql --mes 2024-01 | bq query --use_legacy_sql=false --dry_run
"""

from __future__ import annotations

import argparse
import logging
import re
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from ingestion.cli import arg_mes, configurar_logging
from ingestion.meses import MesForaDoEscopo, formatar_mes, somar_meses, tabela_bronze, validar_escopo
from ingestion.schema_catalog import (
    ARQUIVO_CSV,
    PASTA_CATALOGO,
    Coluna,
    EntradaCatalogo,
    carregar_csv,
    normalizar_nome,
)
from ingestion.sql import renderizar, valores_do_ambiente

logger = logging.getLogger(__name__)

TABELA_SILVER = "`${project}.${silver}.yellow_trips`"
TABELA_ZONAS = "`${project}.${bronze}.taxi_zone_lookup`"
TIPO_ARROW_SEM_DADOS = "null"


@dataclass(frozen=True)
class ColunaAlvo:
    nome: str  # nome na silver
    tipo: str  # tipo BigQuery na silver
    origem: str  # nome no Parquet da TLC
    valor_usd: bool = False  # entra na regra VALOR_NEGATIVO
    sinonimos: tuple[str, ...] = ()  # outros nomes de origem (só com evidência no catálogo)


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
    ColunaAlvo("fare_amount", "FLOAT64", "fare_amount", valor_usd=True),
    ColunaAlvo("extra", "FLOAT64", "extra", valor_usd=True),
    ColunaAlvo("mta_tax", "FLOAT64", "mta_tax", valor_usd=True),
    ColunaAlvo("tip_amount", "FLOAT64", "tip_amount", valor_usd=True),
    ColunaAlvo("tolls_amount", "FLOAT64", "tolls_amount", valor_usd=True),
    ColunaAlvo("improvement_surcharge", "FLOAT64", "improvement_surcharge", valor_usd=True),
    ColunaAlvo("total_amount", "FLOAT64", "total_amount", valor_usd=True),
    ColunaAlvo("congestion_surcharge", "FLOAT64", "congestion_surcharge", valor_usd=True),
    ColunaAlvo("airport_fee", "FLOAT64", "airport_fee", valor_usd=True),
    ColunaAlvo("cbd_congestion_fee", "FLOAT64", "cbd_congestion_fee", valor_usd=True),
)

COLUNAS_VALOR = tuple(c.nome for c in COLUNAS_ORIGEM if c.valor_usd)

# Colunas de zona: (coluna silver, coluna do taxi_zone_lookup no bronze).
COLUNAS_ZONA = (("borough", "Borough"), ("zone", "Zone"), ("service_zone", "service_zone"))
# (lado, coluna) de cada coluna de zona na silver: pu_borough, ..., do_service_zone.
ZONAS_SILVER = tuple((lado, nome) for lado in ("pu", "do") for nome, _ in COLUNAS_ZONA)

# Ordem de colunas do INSERT (= ordem do DDL).
COLUNAS_SILVER: tuple[str, ...] = (
    "mes_referencia",
    *(c.nome for c in COLUNAS_ORIGEM),
    *(f"{lado}_{nome}" for lado, nome in ZONAS_SILVER),
    "schema_version",
    "flag_qualidade",
    "carregado_em",
)




def montar_sinonimos(colunas: Iterable[ColunaAlvo]) -> dict[str, str]:
    """Nome de origem normalizado -> coluna da silver.

    Cada coluna é encontrada pelo nome na silver, pelo nome na TLC e pelos sinônimos
    explícitos. Levanta ValueError se um mesmo nome levar a duas colunas.
    """
    dicionario: dict[str, str] = {}
    for alvo in colunas:
        for nome in (alvo.nome, alvo.origem, *alvo.sinonimos):
            chave = normalizar_nome(nome)
            if dicionario.setdefault(chave, alvo.nome) != alvo.nome:
                raise ValueError(f"o nome {nome!r} levaria a {dicionario[chave]!r} e a {alvo.nome!r}")
    return dicionario


# De 2011-01 a 2026-09, nenhuma coluna precisa de sinônimo explícito: as grafias só
# variam em maiúsculas (airport_fee/Airport_fee), e a normalização resolve. Os
# sinônimos de 2009-2010 estão documentados em docs/schema/escopo.md.
SINONIMOS: dict[str, str] = montar_sinonimos(COLUNAS_ORIGEM)

# Tipo da coluna no bronze (load job do Parquet) para cada tipo Arrow do catálogo.
_TIPOS_ARROW: dict[str, str] = {
    **dict.fromkeys(("int8", "int16", "int32", "int64", "uint8", "uint16", "uint32"), "INT64"),
    **dict.fromkeys(("halffloat", "float", "double"), "FLOAT64"),
    **dict.fromkeys(("string", "large_string", "string_view"), "STRING"),
    **dict.fromkeys(("binary", "large_binary"), "BYTES"),
    **dict.fromkeys(("date32[day]", "date64[ms]"), "DATE"),
    "bool": "BOOL",
}
_DICIONARIO_ARROW = re.compile(r"^dictionary<values=([^,]+),")

# Tipos de origem que o BigQuery converte para cada tipo-alvo (regras de CAST do
# GoogleSQL). Um par fora daqui é erro de compilação da query, que o SAFE_CAST não evita.
CONVERSOES: dict[str, frozenset[str]] = {
    "INT64": frozenset({"INT64", "FLOAT64", "NUMERIC", "STRING", "BOOL"}),
    "FLOAT64": frozenset({"INT64", "FLOAT64", "NUMERIC", "STRING"}),
    "STRING": frozenset({"INT64", "FLOAT64", "NUMERIC", "STRING", "BOOL", "BYTES", "DATE", "DATETIME", "TIMESTAMP"}),
    "DATETIME": frozenset({"DATETIME", "TIMESTAMP", "DATE", "STRING"}),
}

# Nome que pode ir entre crases no SELECT sem escape.
_NOME_SEGURO = re.compile(r"^[A-Za-z0-9_]+$")


def tipo_bigquery(tipo_arrow: str) -> str | None:
    """Tipo da coluna no bronze para um tipo Arrow do catálogo; None se desconhecido."""
    if tipo_arrow in _TIPOS_ARROW:
        return _TIPOS_ARROW[tipo_arrow]
    if tipo_arrow.startswith("timestamp["):
        return "TIMESTAMP"  # o load pode criar TIMESTAMP ou DATETIME; as conversões são as mesmas
    if tipo_arrow.startswith(("decimal128(", "decimal256(")):
        return "NUMERIC"  # NUMERIC ou BIGNUMERIC; as conversões são as mesmas
    dicionario = _DICIONARIO_ARROW.match(tipo_arrow)
    if dicionario:
        return tipo_bigquery(dicionario.group(1))
    return None


@dataclass(frozen=True)
class SqlSilver:
    sql: str  # com placeholders ${project}/${bronze}/${silver}
    ausentes: tuple[str, ...]  # colunas-alvo sem origem com dados no mês (viram NULL)
    incompativeis: tuple[str, ...]  # colunas-alvo cujo tipo de origem não converte (viram NULL)
    desconhecidas: tuple[str, ...]  # colunas de origem fora do dicionário (ficam só no bronze)
    avisos: tuple[str, ...]  # textos para log_execucoes.avisos


def _legivel(texto: str) -> str:
    """Texto de origem seguro para comentário SQL e log (sem quebra de linha nem crase)."""
    return re.sub(r"[\x00-\x1f\x7f`]", "?", texto)


def _casar_origens(entrada: EntradaCatalogo) -> tuple[dict[str, Coluna], tuple[Coluna, ...]]:
    """Coluna da silver -> coluna de origem do mês, mais as colunas de origem desconhecidas."""
    rotulo = formatar_mes(entrada.mes_referencia)
    por_alvo: dict[str, Coluna] = {}
    desconhecidas: list[Coluna] = []
    for coluna in entrada.colunas:
        alvo = SINONIMOS.get(normalizar_nome(coluna.nome))
        if alvo is None:
            desconhecidas.append(coluna)
            continue
        if alvo in por_alvo:
            raise ValueError(
                f"{rotulo}: as colunas {por_alvo[alvo].nome!r} e {coluna.nome!r} correspondem "
                f"à mesma coluna da silver ({alvo})"
            )
        if not _NOME_SEGURO.match(coluna.nome):
            raise ValueError(f"{rotulo}: nome de coluna inesperado {coluna.nome!r} (seria {alvo})")
        por_alvo[alvo] = coluna
    return por_alvo, tuple(desconhecidas)


def _literal_date(mes: date) -> str:
    return f"DATE '{mes.isoformat()}'"


def _filtro_particao(mes: date) -> str:
    """Filtro que cobre a partição mensal inteira (o DELETE vira operação só de metadados)."""
    return f"mes_referencia >= {_literal_date(mes)} AND mes_referencia < {_literal_date(somar_meses(mes, 1))}"


def _flag_qualidade(mes: date) -> str:
    """CASE com o primeiro problema da linha, na ordem de avaliação documentada."""
    inicio = f"DATETIME '{mes.isoformat()} 00:00:00'"
    fim = f"DATETIME '{somar_meses(mes, 1).isoformat()} 00:00:00'"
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
    """SQL idempotente (DELETE da partição + INSERT, numa transação) para o mês da entrada.

    Levanta MesForaDoEscopo para meses anteriores a 2011-01.
    """
    mes = entrada.mes_referencia
    validar_escopo(mes)
    por_alvo, desconhecidas = _casar_origens(entrada)

    selecao: list[str] = []
    ausentes: list[str] = []
    incompativeis: list[str] = []
    avisos: list[str] = []
    for alvo in COLUNAS_ORIGEM:
        origem = por_alvo.get(alvo.nome)
        expressao = f"CAST(NULL AS {alvo.tipo})"
        if origem is None or origem.tipo == TIPO_ARROW_SEM_DADOS:
            ausentes.append(alvo.nome)
        elif tipo_bigquery(origem.tipo) in CONVERSOES[alvo.tipo]:
            expressao = f"SAFE_CAST(`{origem.nome}` AS {alvo.tipo})"
        else:
            incompativeis.append(alvo.nome)
            avisos.append(
                f"TIPO_INCOMPATIVEL: {origem.nome} ({_legivel(origem.tipo)}) não converte para "
                f"{alvo.tipo}; {alvo.nome} fica NULL"
            )
        selecao.append(f"{expressao} AS {alvo.nome}")
    nomes_desconhecidos = tuple(_legivel(c.nome) for c in desconhecidas)
    avisos += [
        f"COLUNA_DESCONHECIDA: {nome} ({_legivel(c.tipo)}) fica só no bronze ({tabela_bronze(mes)})"
        for nome, c in zip(nomes_desconhecidos, desconhecidas)
    ]

    colunas_zona = [f"zona_{lado}.{nome} AS {lado}_{nome}" for lado, nome in ZONAS_SILVER]
    agregados_zona = ", ".join(f"ANY_VALUE({origem}) AS {silver}" for silver, origem in COLUNAS_ZONA)
    virgula = ",\n        "

    sql = f"""-- Gerado por ingestion/silver_sql.py para {formatar_mes(mes)} (schema {entrada.schema_version}). Não editar à mão.
-- Colunas ausentes ou vazias no mês (NULL): {", ".join(ausentes) or "nenhuma"}
-- Tipos incompatíveis (NULL, com aviso): {", ".join(incompativeis) or "nenhum"}
-- Colunas desconhecidas (só no bronze, com aviso): {", ".join(nomes_desconhecidos) or "nenhuma"}
BEGIN
  BEGIN TRANSACTION;

  DELETE FROM {TABELA_SILVER}
  WHERE {_filtro_particao(mes)};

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
    {_literal_date(mes)} AS mes_referencia,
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
    return SqlSilver(
        sql=sql,
        ausentes=tuple(ausentes),
        incompativeis=tuple(incompativeis),
        desconhecidas=tuple(c.nome for c in desconhecidas),
        avisos=tuple(avisos),
    )


def gerar_sql_contagem(mes: date) -> str:
    """Contagens do mês na silver para o log (linhas_silver e linhas_descartadas)."""
    return f"""SELECT
  COUNT(*) AS linhas_silver,
  COUNTIF(flag_qualidade != 'OK') AS linhas_descartadas
FROM {TABELA_SILVER}
WHERE {_filtro_particao(mes)}
"""


# ---------------------------------------------------------------- CLI


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.silver_sql",
        description="Imprime o SQL bronze -> silver de um mês, gerado a partir do catálogo.",
    )
    parser.add_argument("--mes", type=arg_mes, required=True, help="mês (AAAA-MM)")
    parser.add_argument(
        "--catalogo", type=Path, default=PASTA_CATALOGO / ARQUIVO_CSV, help="CSV do catálogo"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configurar_logging()
    try:
        validar_escopo(args.mes)
    except MesForaDoEscopo as erro:
        logger.error("%s", erro)
        return 1
    entradas = {e.mes_referencia: e for e in carregar_csv(args.catalogo)}
    entrada = entradas.get(args.mes)
    if entrada is None:
        logger.error("%s não está em %s; rode o catálogo antes", formatar_mes(args.mes), args.catalogo)
        return 1
    gerado = gerar_sql_silver(entrada)
    if gerado.ausentes:
        logger.info("colunas ausentes ou vazias no mês (viram NULL): %s", ", ".join(gerado.ausentes))
    for aviso in gerado.avisos:
        logger.warning("%s", aviso)
    try:
        sys.stdout.write(renderizar(gerado.sql, valores_do_ambiente()))
    except ValueError as erro:
        logger.error("%s", erro)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
