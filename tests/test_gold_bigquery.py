"""Compara cada consulta no gold com a mesma pergunta respondida direto na silver.

Roda no BigQuery de verdade, por isso fica fora da suíte padrão. Precisa de:
  - ADC (gcloud auth application-default login) e roles/bigquery.jobUser;
  - as variáveis de ambiente da ingestão (ingestion/config.py);
  - a silver, o gold e as tabelas de consumo do período.

Só leitura. Com o período padrão (2022), lê no máximo 5,4 GiB da silver (cerca de US$ 0,03) e uns
100 MB do gold e do consumo.

    RODAR_TESTES_BIGQUERY=1 pytest -m bigquery

Com GOLD_MES=AAAA-MM, compara só esse mês, qualquer que seja o resto do gold (2022-01: uns
0,4 GiB da silver):

    GOLD_MES=2022-01 RODAR_TESTES_BIGQUERY=1 pytest -m bigquery
"""

from __future__ import annotations

import math
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from ingestion.config import Config
from ingestion.meses import parse_mes
from ingestion.parametros_gold import valores_periodo
from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]
QUERIES = RAIZ / "transformations/queries"
CONSULTAS = sorted(p.name for p in QUERIES.glob("q*.sql"))

# Por consulta: o BigQuery recusa (sem cobrar) uma consulta que passaria disso.
LIMITE_BYTES = 5 * 1024**3
# Somas FLOAT64 feitas em ordens diferentes diferem nos últimos dígitos.
TOLERANCIA_RELATIVA = 1e-9

PERIODO = "BETWEEN DATE '${consulta_inicio}' AND DATE '${consulta_fim}'"
TOTAL_GOLD = "SELECT SUM(corridas) AS corridas FROM `${project}.${gold}.agg_corridas_dia` WHERE mes_referencia " + PERIODO
TOTAL_CONSUMO = "SELECT SUM(corridas) AS corridas FROM `${project}.${gold}.agg_q4_corridas_invalidas` WHERE data_referencia " + PERIODO
TOTAL_SILVER = "SELECT COUNT(*) AS corridas FROM `${project}.${silver}.yellow_trips` WHERE mes_referencia " + PERIODO

pytestmark = [
    pytest.mark.bigquery,
    pytest.mark.skipif(
        os.environ.get("RODAR_TESTES_BIGQUERY") != "1",
        reason="consulta o BigQuery (lê ~5,4 GiB): defina RODAR_TESTES_BIGQUERY=1",
    ),
]

Linhas = list[tuple[Any, ...]]


@pytest.fixture(scope="module")
def consultar() -> Callable[[str], Linhas]:
    """Roda um SQL com placeholders e devolve as linhas como tuplas."""
    bigquery = pytest.importorskip("google.cloud.bigquery")
    config = Config.do_ambiente()
    valores = config.valores_sql()
    if gold_mes := os.environ.get("GOLD_MES"):
        valores = {**valores, **valores_periodo(parse_mes(gold_mes), parse_mes(gold_mes))}
    cliente = bigquery.Client(project=config.projeto, location=config.localizacao)
    job_config = bigquery.QueryJobConfig(maximum_bytes_billed=LIMITE_BYTES)

    def _consultar(sql: str) -> Linhas:
        resultado = cliente.query(renderizar(sql, valores), job_config=job_config).result()
        return [tuple(linha.values()) for linha in resultado]

    return _consultar


def _mesmo_valor(gold: Any, silver: Any) -> bool:
    if isinstance(gold, float) and isinstance(silver, float):
        return math.isclose(gold, silver, rel_tol=TOLERANCIA_RELATIVA)
    return gold == silver


def _ler(caminho: Path) -> str:
    return caminho.read_text(encoding="utf-8")


@pytest.mark.parametrize("consulta", CONSULTAS)
def test_consulta_no_gold_igual_a_silver(consulta, consultar):
    gold = consultar(_ler(QUERIES / consulta))
    silver = consultar(_ler(QUERIES / "silver" / consulta))
    assert silver, "a referência na silver não devolveu linhas: a silver está carregada?"
    assert len(gold) == len(silver), f"gold={gold}\nsilver={silver}"
    for numero, (linha_gold, linha_silver) in enumerate(zip(gold, silver), start=1):
        assert len(linha_gold) == len(linha_silver)
        assert all(map(_mesmo_valor, linha_gold, linha_silver)), (
            f"linha {numero}: gold={linha_gold} silver={linha_silver}"
        )


def test_gold_e_consumo_tem_todas_as_corridas_do_periodo(consultar):
    assert consultar(TOTAL_GOLD) == consultar(TOTAL_CONSUMO) == consultar(TOTAL_SILVER)


def test_q4_invalidas_distintas_entre_a_maior_falha_e_a_soma(consultar):
    [(invalidas, *falhas)] = consultar(_ler(QUERIES / "q4_corridas_invalidas.sql"))
    assert max(falhas) <= invalidas <= sum(falhas)
