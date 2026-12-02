"""Testes do SQL do gold e das consultas (sem acesso ao BigQuery)."""

import re
from pathlib import Path

import pytest

from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]
GOLD = "transformations/gold/agg_corridas_dia.sql"
VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}
FILTRO_PERIODO = "mes_referencia BETWEEN DATE '${gold_mes_inicio}' AND DATE '${gold_mes_fim}'"
# Seis condições da regra de corrida válida, na forma `NOT COALESCE(...) AS falha_x`.
_CONDICAO = re.compile(r"^\s*(NOT COALESCE\(.+\) AS falha_\w+),?$", re.M)


def _ler(caminho: str) -> str:
    return (RAIZ / caminho).read_text(encoding="utf-8")


def test_lista_de_colunas_segue_a_ordem_do_select(colunas_ddl, colunas_select):
    # Com lista de colunas no CREATE ... AS SELECT, o BigQuery casa as colunas pela posição.
    assert [nome for nome, _ in colunas_ddl(GOLD)] == colunas_select(_ler(GOLD))


def test_gold_le_so_a_silver_no_periodo_da_entrega():
    sql = _ler(GOLD)
    assert re.findall(r"`\$\{project\}\.\$\{(\w+)\}\.(\w+)`", sql) == [("gold", "agg_corridas_dia"), ("silver", "yellow_trips")]
    assert FILTRO_PERIODO in sql
    assert "DATE '2022-01-01' AND DATE '2022-12-01'" in renderizar(sql, VALORES)


def test_gold_tem_as_seis_condicoes_da_regra():
    nomes = [c.rsplit(" AS ", 1)[1] for c in _CONDICAO.findall(_ler(GOLD))]
    assert nomes == ["falha_distancia", "falha_valor", "falha_ordem", "falha_duracao", "falha_origem", "falha_destino"]


def test_gold_renderiza_os_limites_da_regra():
    sql = renderizar(_ler(GOLD), VALORES)
    assert "NOT COALESCE(trip_distance > 0, FALSE) AS falha_distancia" in sql
    assert (
        "NOT COALESCE(dropoff_datetime BETWEEN DATETIME_ADD(pickup_datetime, INTERVAL 60 SECOND) "
        "AND DATETIME_ADD(pickup_datetime, INTERVAL 10800 SECOND), FALSE) AS falha_duracao"
    ) in sql
    assert "NOT COALESCE(total_amount > 0, FALSE) AS falha_valor" in sql
    assert "NOT COALESCE(dropoff_datetime > pickup_datetime, FALSE) AS falha_ordem" in sql
    assert "pu_location_id BETWEEN 1 AND 263" in sql
    assert "do_location_id BETWEEN 1 AND 263" in sql


# ---------------------------------------------------------------- consultas (transformations/queries/)

QUERIES = RAIZ / "transformations/queries"
CONSULTAS = sorted(p.name for p in QUERIES.glob("q*.sql"))
_TABELA = re.compile(r"`\$\{project\}\.\$\{(\w+)\}\.(\w+)`")


def test_consultas_obrigatorias_existem_com_referencia_na_silver():
    assert CONSULTAS == ["q2_um_dia.sql", "q3_por_pagamento.sql", "q4_corridas_invalidas.sql", "q6_destinos.sql"]
    assert sorted(p.name for p in (QUERIES / "silver").glob("*.sql")) == CONSULTAS


@pytest.mark.parametrize("consulta", CONSULTAS)
def test_consulta_le_so_o_gold(consulta):
    assert set(_TABELA.findall((QUERIES / consulta).read_text(encoding="utf-8"))) == {("gold", "agg_corridas_dia")}


@pytest.mark.parametrize("consulta", CONSULTAS)
def test_referencia_le_so_a_silver_no_periodo_do_gold(consulta):
    sql = (QUERIES / "silver" / consulta).read_text(encoding="utf-8")
    assert set(_TABELA.findall(sql)) == {("silver", "yellow_trips")}
    assert FILTRO_PERIODO in sql


@pytest.mark.parametrize("consulta", CONSULTAS)
def test_consulta_e_referencia_devolvem_as_mesmas_colunas(consulta, colunas_select):
    gold = (QUERIES / consulta).read_text(encoding="utf-8")
    silver = (QUERIES / "silver" / consulta).read_text(encoding="utf-8")
    assert colunas_select(gold) == colunas_select(silver)


def test_q4_usa_na_silver_as_mesmas_condicoes_do_gold():
    referencia = (QUERIES / "silver/q4_corridas_invalidas.sql").read_text(encoding="utf-8")
    assert _CONDICAO.findall(referencia) == _CONDICAO.findall(_ler(GOLD))


def test_q4_devolve_as_colunas_pedidas(colunas_select):
    assert colunas_select((QUERIES / "q4_corridas_invalidas.sql").read_text(encoding="utf-8")) == [
        "corridas_invalidas", "falha_distancia", "falha_valor", "falha_ordem",
        "falha_duracao", "falha_origem", "falha_destino",
    ]
