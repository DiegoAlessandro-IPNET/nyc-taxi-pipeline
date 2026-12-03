"""Testes do SQL incremental do gold (sem acesso ao BigQuery)."""

import re
from datetime import date

import pytest

from ingestion import gold_sql as gs
from ingestion.sql import renderizar

VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}
JAN, FEV = date(2022, 1, 1), date(2022, 2, 1)
GOLD = "transformations/gold/agg_corridas_dia.sql"


def _corpo(sql):
    """SQL sem comentários, com espaços normalizados."""
    return re.sub(r"\s+", " ", re.sub(r"--[^\n]*", "", sql)).strip()


def test_colunas_do_insert_iguais_as_do_create_e_do_select(colunas_ddl, colunas_select):
    assert list(gs.COLUNAS_GOLD) == [nome for nome, _ in colunas_ddl(GOLD)]
    assert list(gs.COLUNAS_GOLD) == colunas_select(gs.gerar_select([JAN]))
    assert list(gs.COLUNAS_GOLD) == colunas_select(gs.sql_completo())


def test_incremental_apaga_e_insere_o_mesmo_mes_numa_transacao():
    sql = _corpo(renderizar(gs.gerar_sql_incremental([JAN]), VALORES))
    filtro = "mes_referencia IN (DATE '2022-01-01')"
    assert sql.count(filtro) == 2  # o DELETE e a leitura da silver
    assert f"DELETE FROM `p.g.agg_corridas_dia` WHERE {filtro};" in sql
    assert f"FROM `p.s.yellow_trips` WHERE {filtro}" in sql
    etapas = ["BEGIN TRANSACTION;", "DELETE FROM", "INSERT INTO", "COMMIT TRANSACTION;", "ROLLBACK TRANSACTION;", "RAISE "]
    posicoes = [sql.index(e) for e in etapas]
    assert posicoes == sorted(posicoes) and all(sql.count(e) == 1 for e in etapas)


def test_incremental_nao_recria_nem_toca_em_outra_tabela():
    sql = renderizar(gs.gerar_sql_incremental([JAN]), VALORES)
    assert not re.search(r"\b(CREATE|REPLACE|DROP|TRUNCATE|MERGE|UPDATE|ALTER)\b", _corpo(sql))
    escritas = re.findall(r"(DELETE FROM|INSERT INTO) `([^`]+)`", sql)
    assert escritas == [("DELETE FROM", "p.g.agg_corridas_dia"), ("INSERT INTO", "p.g.agg_corridas_dia")]
    assert set(re.findall(r"`([^`]+)`", sql)) == {"p.g.agg_corridas_dia", "p.s.yellow_trips"}
    assert "BETWEEN DATE '" not in sql and "${" not in sql


def test_todos_os_meses_num_delete_e_num_insert_ordenados_e_sem_repeticao():
    sql = _corpo(renderizar(gs.gerar_sql_incremental([FEV, JAN, FEV]), VALORES))
    assert sql.count("mes_referencia IN (DATE '2022-01-01', DATE '2022-02-01')") == 2
    assert sql.count("DELETE FROM") == sql.count("INSERT INTO") == 1


def test_select_incremental_so_muda_o_filtro_em_relacao_ao_completo():
    # Mesma regra, mesmas medidas e mesmo grão: só o filtro de meses difere.
    completo = "WITH\n" + gs.sql_completo().split("\nAS\nWITH\n")[1].rstrip().removesuffix(";")
    incremental = gs.gerar_select([JAN])
    assert incremental.replace("    WHERE mes_referencia IN (DATE '2022-01-01')\n", "") == completo
    assert incremental != completo


def test_mes_do_arquivo_esta_no_grao():
    # Sem ele no GROUP BY, o DELETE de um mês apagaria corridas vindas de outro arquivo.
    assert gs.gerar_select([JAN]).endswith("GROUP BY mes_referencia, dia, payment_type, do_location_id")


@pytest.mark.parametrize("mes", [date(2011, 1, 1), date(2019, 1, 1), date(2021, 12, 1), date(2026, 6, 1)])
def test_aceita_qualquer_mes_do_escopo(mes):
    sql = _corpo(renderizar(gs.gerar_sql_incremental([JAN, mes]), VALORES))
    assert sql.count(f"DATE '{mes.isoformat()}'") == sql.count("DATE '2022-01-01'") == 2


@pytest.mark.parametrize(
    ("meses", "mensagem"),
    [
        ([date(2010, 12, 1)], "fora do escopo"),
        ([JAN, date(2009, 1, 1)], "2009-01 está fora do escopo"),
        ([], "nenhum mês"),
        ([date(2022, 1, 15)], "1º dia"),
    ],
)
@pytest.mark.parametrize("gerar", [gs.gerar_select, gs.gerar_sql_incremental])
def test_meses_recusados(gerar, meses, mensagem):
    with pytest.raises(ValueError, match=mensagem):
        gerar(meses)


@pytest.mark.parametrize("troca", [("\nAS\nWITH\n", "\nAS WITH\n"), (gs.ORIGEM_SILVER, gs.ORIGEM_SILVER.rstrip() + " AS t\n")])
def test_sql_com_outra_forma_e_recusado(monkeypatch, tmp_path, troca):
    arquivo = tmp_path / "agg.sql"
    arquivo.write_text(gs.sql_completo().replace(*troca), encoding="utf-8")
    monkeypatch.setattr(gs, "SQL_GOLD", arquivo)
    with pytest.raises(gs.SqlGoldInesperado):
        gs.gerar_sql_incremental([JAN])


def test_cli(monkeypatch, capsys):
    for variavel in ("GCP_PROJECT_ID", "BQ_DATASET_SILVER", "BQ_DATASET_GOLD"):
        monkeypatch.setenv(variavel, "x")
    assert gs.main(["--mes", "2022-01", "--mes", "2022-02"]) == 0
    assert "DELETE FROM `x.x.agg_corridas_dia`" in capsys.readouterr().out
    assert gs.main(["--mes", "2022-01", "--so-select"]) == 0
    saida = capsys.readouterr().out
    assert saida.startswith("WITH\n") and "DELETE" not in saida
    with pytest.raises(SystemExit):
        gs.main(["--mes", "2010-12"])
