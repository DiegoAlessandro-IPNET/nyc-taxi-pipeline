"""Testes do SQL das tabelas de consumo (sem acesso ao BigQuery). Os números: test_periodo.py."""

import re
from pathlib import Path

import pytest

from ingestion.gold_sql import NOME_GOLD, PASTA_CONSUMO, TABELAS_CONSUMO, sql_consumo
from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]
QUERIES = RAIZ / "transformations/queries"
VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}
DATA_REFERENCIA = "IF(DATE_TRUNC(dia, MONTH) = mes_referencia, dia, mes_referencia) AS data_referencia"
DIMENSOES = {
    "agg_q2_um_dia": ["data_referencia"],
    "agg_q3_por_pagamento": ["data_referencia", "payment_type"],
    "agg_q4_corridas_invalidas": ["data_referencia"],
    "agg_q6_destinos": ["data_referencia", "do_location_id", "zona", "borough"],
}


def _normalizar(sql):
    """Sem comentários, com espaços normalizados e sem o ponto e vírgula final."""
    return re.sub(r"\s+", " ", re.sub(r"--[^\n]*", "", sql)).strip().removesuffix(";").strip()


def _select(tabela):
    """Do SELECT em diante (o que calcula a tabela)."""
    return _normalizar(sql_consumo(tabela).split("\nAS\n", 1)[1])


def test_uma_tabela_por_consulta_obrigatoria():
    assert sorted(p.stem for p in PASTA_CONSUMO.glob("*")) == sorted(TABELAS_CONSUMO) == sorted(DIMENSOES)
    assert sorted(f"agg_{p.stem}" for p in QUERIES.glob("q*.sql")) == sorted(TABELAS_CONSUMO)


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_escreve_so_a_propria_tabela_e_le_so_o_gold(tabela):
    sql = _normalizar(renderizar(sql_consumo(tabela), VALORES))
    assert re.findall(r"`([^`]+)`", sql) == [f"p.g.{tabela}", f"p.g.{NOME_GOLD}"]
    assert sql.startswith(f"CREATE OR REPLACE TABLE `p.g.{tabela}` (")
    assert len(re.findall(r"\b(CREATE|INSERT|DELETE|MERGE|UPDATE|DROP|TRUNCATE|ALTER)\b", sql)) == 1
    assert ";" not in sql  # uma instrução só


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_uma_linha_por_dia_e_so_somas(tabela, colunas_select):
    select = _select(tabela)
    assert select.startswith(f"SELECT {DATA_REFERENCIA}, ")
    assert select.endswith(f"GROUP BY {', '.join(DIMENSOES[tabela])}")
    medidas = [c for c in colunas_select(sql_consumo(tabela)) if c not in DIMENSOES[tabela]]
    assert medidas and all(f"SUM({c}) AS {c}" in select for c in medidas)
    # médias, percentuais e rankings não se somam: ficam para o Looker
    assert not re.search(r"\b(AVG|SAFE_DIVIDE|ROW_NUMBER|RANK|LIMIT|ORDER BY|DISTINCT|HAVING)\b|/", select)


@pytest.mark.parametrize("arquivo", sorted((RAIZ / "transformations/gold").rglob("*.sql")), ids=lambda p: p.name)
def test_gold_e_consumo_sem_periodo_fixo(arquivo):
    sql = renderizar(_normalizar(arquivo.read_text(encoding="utf-8")), VALORES)
    assert not re.search(r"\b20\d\d\b", sql)  # nenhum ano
    assert "consulta_" not in arquivo.read_text(encoding="utf-8")


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_sem_particao_nem_cluster(tabela):
    # As tabelas já existem sem cluster: o BigQuery recusaria o CREATE OR REPLACE com outro.
    assert not re.search(r"\b(PARTITION|CLUSTER) BY\b", _normalizar(sql_consumo(tabela)))


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_colunas_do_create_seguem_o_select(tabela, colunas_ddl, colunas_select):
    # Com lista de colunas no CREATE ... AS SELECT, o BigQuery casa as colunas pela posição.
    colunas = [nome for nome, _ in colunas_ddl(f"transformations/gold/consumo/{tabela}.sql")]
    assert colunas == colunas_select(sql_consumo(tabela))
    assert ("data_referencia", "DATE") == colunas_ddl(f"transformations/gold/consumo/{tabela}.sql")[0]


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_sem_expiracao_e_com_descricoes(tabela, colunas_ddl):
    sql = sql_consumo(tabela)
    assert "expiration_timestamp = NULL" in sql
    colunas = colunas_ddl(f"transformations/gold/consumo/{tabela}.sql")
    assert sql.count("description = '") == len(colunas) + 1  # uma por coluna e a da tabela


def test_filtros_que_fazem_parte_da_pergunta():
    filtros = {t: re.findall(r"WHERE (.+?) GROUP BY", _select(t)) for t in TABELAS_CONSUMO}
    assert filtros == {
        "agg_q2_um_dia": [],
        "agg_q3_por_pagamento": ["payment_type IS NOT NULL"],
        "agg_q4_corridas_invalidas": [],
        "agg_q6_destinos": ["do_location_id NOT IN (264, 265)"],
    }
