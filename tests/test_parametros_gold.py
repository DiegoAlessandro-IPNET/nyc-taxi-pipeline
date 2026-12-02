import re
from datetime import date

import pytest

from ingestion.parametros_gold import PARAMETROS_GOLD, ParametrosInvalidos, valores_sql, valores_sql_de_um_mes
from ingestion.sql import renderizar


def test_valores_padrao_da_entrega():
    valores = valores_sql()
    del valores["gold_parametros"]
    assert valores == {
        "gold_mes_inicio": "2022-01-01",
        "gold_mes_fim": "2022-12-01",
        "regra_distancia_minima": "0",
        "regra_valor_minimo": "0",
        "regra_duracao_min_segundos": "60",
        "regra_duracao_max_segundos": "10800",
        "regra_location_id_min": "1",
        "regra_location_id_max": "263",
    }


def test_valores_de_um_mes_so_mudam_o_periodo():
    valores = valores_sql_de_um_mes(date(2022, 3, 1))
    assert (valores["gold_mes_inicio"], valores["gold_mes_fim"]) == ("2022-03-01", "2022-03-01")
    periodo = {"gold_mes_inicio", "gold_mes_fim", "gold_parametros"}
    assert {k: v for k, v in valores.items() if k not in periodo} == {
        k: v for k, v in valores_sql().items() if k not in periodo
    }


def test_resumo_dos_parametros_muda_com_qualquer_um():
    resumo = valores_sql()["gold_parametros"]
    assert re.fullmatch(r"[0-9a-f]{12}", resumo)  # válido como label do BigQuery
    assert valores_sql()["gold_parametros"] == resumo
    assert valores_sql({**PARAMETROS_GOLD, "regra_valor_minimo": 1})["gold_parametros"] != resumo
    assert valores_sql_de_um_mes(date(2022, 1, 1))["gold_parametros"] != resumo  # gold parcial não passa por completo


def test_numero_decimal_vira_literal():
    assert valores_sql({**PARAMETROS_GOLD, "regra_distancia_minima": 0.1})["regra_distancia_minima"] == "0.1"


@pytest.mark.parametrize(
    ("chave", "valor"),
    [
        ("gold_mes_inicio", date(2022, 1, 15)),  # não é 1º dia do mês
        ("gold_mes_inicio", "2022-01-01"),  # texto em vez de date
        ("gold_mes_inicio", date(2023, 1, 1)),  # depois do fim
        ("regra_distancia_minima", "0; DROP TABLE x"),
        ("regra_valor_minimo", True),
        ("regra_valor_minimo", float("nan")),
        ("regra_duracao_min_segundos", 1.5),  # INTERVAL ... SECOND exige inteiro
        ("regra_duracao_min_segundos", -1),
        ("regra_duracao_max_segundos", 59),  # menor que o mínimo
        ("regra_location_id_min", 300),  # maior que o máximo
    ],
)
def test_parametro_invalido(chave, valor):
    with pytest.raises(ParametrosInvalidos):
        valores_sql({**PARAMETROS_GOLD, chave: valor})


def test_chave_faltando_ou_sobrando():
    faltando = {k: v for k, v in PARAMETROS_GOLD.items() if k != "regra_valor_minimo"}
    with pytest.raises(ParametrosInvalidos, match="regra_valor_minimo"):
        valores_sql(faltando)
    with pytest.raises(ParametrosInvalidos, match="regra_nova"):
        valores_sql({**PARAMETROS_GOLD, "regra_nova": 1})


def test_renderizar_inclui_parametros_do_gold():
    sql = "WHERE x BETWEEN ${regra_location_id_min} AND ${regra_location_id_max} AND d >= DATE '${gold_mes_inicio}'"
    assert renderizar(sql, {}) == "WHERE x BETWEEN 1 AND 263 AND d >= DATE '2022-01-01'"


def test_renderizar_valores_tem_prioridade_sobre_os_parametros():
    assert renderizar("${regra_location_id_max}", {"regra_location_id_max": "265"}) == "265"
