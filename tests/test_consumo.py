"""Testes do SQL das tabelas de consumo (sem acesso ao BigQuery)."""

import re
from pathlib import Path

import pytest

from ingestion.gold_sql import NOME_GOLD, PASTA_CONSUMO, TABELAS_CONSUMO, sql_consumo
from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]
QUERIES = RAIZ / "transformations/queries"
VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}


def _normalizar(sql):
    """Sem comentários, com espaços normalizados e sem o ponto e vírgula final."""
    return re.sub(r"\s+", " ", re.sub(r"--[^\n]*", "", sql)).strip().removesuffix(";").strip()


def _consulta(tabela):
    return (QUERIES / f"{tabela.removeprefix('agg_')}.sql").read_text(encoding="utf-8")


def test_uma_tabela_por_consulta_obrigatoria():
    assert sorted(p.stem for p in PASTA_CONSUMO.glob("*")) == sorted(TABELAS_CONSUMO)
    assert sorted(f"agg_{p.stem}" for p in QUERIES.glob("q*.sql")) == sorted(TABELAS_CONSUMO)


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_escreve_so_a_propria_tabela_e_le_so_o_gold(tabela):
    sql = _normalizar(renderizar(sql_consumo(tabela), VALORES))
    assert re.findall(r"`([^`]+)`", sql) == [f"p.g.{tabela}", f"p.g.{NOME_GOLD}"]
    assert sql.startswith(f"CREATE OR REPLACE TABLE `p.g.{tabela}` (")
    assert len(re.findall(r"\b(CREATE|INSERT|DELETE|MERGE|UPDATE|DROP|TRUNCATE|ALTER)\b", sql)) == 1
    assert ";" not in sql  # uma instrução só


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_responde_com_a_consulta_obrigatoria_sem_mudanca(tabela):
    resposta = re.search(r"WITH resposta AS \( (.+) \) SELECT ", _normalizar(sql_consumo(tabela))).group(1)
    assert resposta == _normalizar(_consulta(tabela))


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_colunas_do_create_seguem_o_select_e_incluem_as_da_consulta(tabela, colunas_ddl, colunas_select):
    # Com lista de colunas no CREATE ... AS SELECT, o BigQuery casa as colunas pela posição.
    colunas = [nome for nome, _ in colunas_ddl(f"transformations/gold/consumo/{tabela}.sql")]
    assert colunas == colunas_select(sql_consumo(tabela))
    da_consulta = colunas_select("\n" + _consulta(tabela))
    assert [c for c in colunas if c in da_consulta] == da_consulta
    assert set(colunas) - set(da_consulta) <= {"dia", "posicao"}


@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_sem_expiracao_e_com_descricoes(tabela, colunas_ddl):
    sql = sql_consumo(tabela)
    assert "expiration_timestamp = NULL" in sql
    colunas = colunas_ddl(f"transformations/gold/consumo/{tabela}.sql")
    assert sql.count("description = '") == len(colunas) + 1  # uma por coluna e a da tabela


def test_q2_grava_o_mesmo_dia_que_filtra():
    assert re.findall(r"DATE '([^']+)'", _normalizar(sql_consumo("agg_q2_um_dia"))) == ["2022-01-15"] * 2
