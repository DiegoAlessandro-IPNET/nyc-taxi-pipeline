"""Renderiza os arquivos SQL de transformations/ trocando os placeholders.

Placeholders:
  - ${project}, ${bronze}, ${silver}, ${gold}: variáveis de ambiente GCP_PROJECT_ID,
    BQ_DATASET_BRONZE, BQ_DATASET_SILVER e BQ_DATASET_GOLD;
  - ${regra_*} e ${gold_parametros}: limites da regra de corrida válida;
    ${consulta_*}: período das consultas. De ingestion/parametros_gold.py (sempre incluídos;
    quem chama pode sobrescrever).

Uso (imprime o SQL pronto, para conferir ou mandar ao bq):
    python -m ingestion.sql transformations/ddl/silver/yellow_trips.sql \
        | bq query --use_legacy_sql=false --location=us-central1

--periodo AAAA-MM AAAA-MM troca o período das consultas de transformations/queries/ (padrão:
2022, o da apresentação). O gold e as tabelas de consumo não têm filtro de período.
"""

from __future__ import annotations

import argparse
import os
import string
import sys
from collections.abc import Mapping
from pathlib import Path

from ingestion.cli import arg_mes
from ingestion.config import PLACEHOLDERS_SQL, VARIAVEIS
from ingestion.parametros_gold import valores_sql as valores_parametros_gold
from ingestion.parametros_gold import valores_periodo

# placeholder -> variável de ambiente (derivado do config.py, fonte única)
VARIAVEIS_AMBIENTE = {chave: VARIAVEIS[campo] for chave, campo in PLACEHOLDERS_SQL.items()}


def valores_do_ambiente(ambiente: Mapping[str, str] = os.environ) -> dict[str, str]:
    """Valores dos placeholders a partir das variáveis de ambiente definidas.

    Aceita ambiente parcial (a CLI só precisa das variáveis usadas no arquivo);
    a ingestão usa Config.valores_sql(), que exige todas.
    """
    return {chave: ambiente[var] for chave, var in VARIAVEIS_AMBIENTE.items() if var in ambiente}


def renderizar(sql: str, valores: Mapping[str, str]) -> str:
    """Substitui os placeholders; falha se algum usado no SQL não tiver valor.

    Os parâmetros de parametros_gold.py (regra e período das consultas) entram sempre; `valores`
    tem prioridade.
    """
    try:
        return string.Template(sql).substitute({**valores_parametros_gold(), **valores})
    except KeyError as erro:
        chave = erro.args[0]
        variavel = VARIAVEIS_AMBIENTE.get(chave, "?")
        raise ValueError(f"placeholder ${{{chave}}} sem valor (defina {variavel})") from erro


def renderizar_arquivo(caminho: Path, valores: Mapping[str, str] | None = None) -> str:
    """Lê e renderiza um arquivo SQL (por padrão com os valores do ambiente)."""
    return renderizar(caminho.read_text(encoding="utf-8"), valores or valores_do_ambiente())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.sql", description="Imprime um arquivo SQL com os placeholders trocados."
    )
    parser.add_argument("arquivo", type=Path)
    parser.add_argument(
        "--periodo", type=arg_mes, nargs=2, metavar=("INICIO", "FIM"),
        help="meses (AAAA-MM) das consultas de transformations/queries/, inclusivos (padrão: 2022)",
    )
    args = parser.parse_args(argv)
    valores = valores_do_ambiente()
    try:
        if args.periodo:
            valores |= valores_periodo(*args.periodo)
        sys.stdout.write(renderizar_arquivo(args.arquivo, valores))
    except ValueError as erro:
        parser.error(str(erro))
    return 0


if __name__ == "__main__":
    sys.exit(main())
