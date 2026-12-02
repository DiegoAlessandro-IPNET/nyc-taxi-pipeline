"""SQL do gold: carga incremental de agg_corridas_dia e tabelas de consumo.

Fonte única: transformations/gold/agg_corridas_dia.sql (a reconstrução completa). O
incremental usa o mesmo SELECT, com o filtro de período trocado pela lista de meses:
  DELETE das linhas dos meses + INSERT a partir da silver, numa transação.
Rodar de novo não duplica. Um mês fora do período do gold (parametros_gold.py) é recusado.

As tabelas de consumo (transformations/gold/consumo/, uma por consulta obrigatória) são
CREATE OR REPLACE que leem só agg_corridas_dia.

Uso (imprime o SQL pronto, para conferir ou estimar os bytes):
    python -m ingestion.gold_sql --mes 2022-01 [--mes 2022-02]
    python -m ingestion.gold_sql --mes 2022-01 --so-select   # dry-run da leitura da silver
Para executar com as conferências: python -m ingestion.bigquery_load --atualizar-gold 2022-01
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Iterable
from datetime import date
from pathlib import Path

from ingestion.cli import arg_mes
from ingestion.meses import formatar_mes
from ingestion.parametros_gold import PARAMETROS_GOLD
from ingestion.sql import renderizar, valores_do_ambiente

SQL_GOLD = Path(__file__).resolve().parents[1] / "transformations/gold/agg_corridas_dia.sql"
NOME_GOLD = "agg_corridas_dia"
TABELA_GOLD = f"`${{project}}.${{gold}}.{NOME_GOLD}`"

# Uma por arquivo de transformations/gold/consumo/, na ordem em que são montadas.
PASTA_CONSUMO = SQL_GOLD.parent / "consumo"
TABELAS_CONSUMO = ("agg_q2_um_dia", "agg_q3_por_pagamento", "agg_q4_corridas_invalidas", "agg_q6_destinos")

# Na ordem do CREATE e do SELECT (tests/test_gold_sql.py confere).
COLUNAS_GOLD = (
    "mes_referencia", "dia", "payment_type", "do_location_id", "do_borough", "do_zone",
    "corridas", "soma_total_amount", "qtd_total_amount", "soma_trip_distance", "qtd_trip_distance",
    "corridas_invalidas", "falha_distancia", "falha_valor", "falha_ordem", "falha_duracao",
    "falha_origem", "falha_destino",
)

FILTRO_PERIODO = "mes_referencia BETWEEN DATE '${gold_mes_inicio}' AND DATE '${gold_mes_fim}'"
_INICIO_SELECT = "\nAS\nWITH\n"


class SqlGoldInesperado(ValueError):
    """agg_corridas_dia.sql mudou de forma: não dá para separar o SELECT com segurança."""


def sql_completo() -> str:
    """CREATE OR REPLACE da tabela inteira (com placeholders)."""
    return SQL_GOLD.read_text(encoding="utf-8")


def sql_consumo(tabela: str) -> str:
    """CREATE OR REPLACE de uma tabela de consumo (com placeholders)."""
    return (PASTA_CONSUMO / f"{tabela}.sql").read_text(encoding="utf-8")


def separar_meses(meses: Iterable[date]) -> tuple[list[date], list[date]]:
    """(meses no período do gold, meses fora dele), ordenados e sem repetição."""
    inicio, fim = PARAMETROS_GOLD["gold_mes_inicio"], PARAMETROS_GOLD["gold_mes_fim"]
    unicos = sorted(set(meses))
    return [m for m in unicos if inicio <= m <= fim], [m for m in unicos if not inicio <= m <= fim]


def _filtro_meses(meses: list[date]) -> str:
    return f"mes_referencia IN ({', '.join(f"DATE '{m.isoformat()}'" for m in meses)})"


def _validar_meses(meses: Iterable[date]) -> list[date]:
    dentro, fora = separar_meses(meses)
    if fora:
        raise ValueError(f"fora do período do gold: {', '.join(map(formatar_mes, fora))}")
    if not dentro:
        raise ValueError("nenhum mês para atualizar no gold")
    if any(m.day != 1 for m in dentro):
        raise ValueError("o mês deve ser o 1º dia (mes_referencia)")
    return dentro


def gerar_select(meses: Iterable[date]) -> str:
    """O SELECT da reconstrução completa, restrito aos meses (sem ponto e vírgula no fim)."""
    meses = _validar_meses(meses)
    sql = sql_completo()
    if sql.count(_INICIO_SELECT) != 1 or sql.count(FILTRO_PERIODO) != 1:
        raise SqlGoldInesperado(f"{SQL_GOLD.name}: esperado um 'AS / WITH' e um filtro de período")
    select = "WITH\n" + sql.split(_INICIO_SELECT, 1)[1]
    return select.replace(FILTRO_PERIODO, _filtro_meses(meses)).rstrip().removesuffix(";")


def gerar_sql_incremental(meses: Iterable[date]) -> str:
    """DELETE + INSERT dos meses, numa transação (com placeholders)."""
    meses = _validar_meses(meses)
    return f"""-- Gerado por ingestion/gold_sql.py para {", ".join(map(formatar_mes, meses))}. Não editar à mão.
BEGIN
  BEGIN TRANSACTION;

  DELETE FROM {TABELA_GOLD}
  WHERE {_filtro_meses(meses)};

  INSERT INTO {TABELA_GOLD} (
    {", ".join(COLUNAS_GOLD)}
  )
{gerar_select(meses)};

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
"""


# ---------------------------------------------------------------- CLI


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.gold_sql", description="Imprime o SQL incremental do gold para os meses informados."
    )
    parser.add_argument("--mes", type=arg_mes, action="append", required=True, metavar="AAAA-MM", help="pode repetir")
    parser.add_argument("--so-select", action="store_true", help="só o SELECT (não precisa da tabela do gold)")
    args = parser.parse_args(argv)
    try:
        sql = gerar_select(args.mes) + ";\n" if args.so_select else gerar_sql_incremental(args.mes)
        sys.stdout.write(renderizar(sql, valores_do_ambiente()))
    except ValueError as erro:
        parser.error(str(erro))
    return 0


if __name__ == "__main__":
    sys.exit(main())
