import hashlib
import json
import re
from datetime import date
from pathlib import Path

import pytest

from ingestion import parametros_gold
from ingestion.parametros_gold import PARAMETROS_GOLD, ParametrosInvalidos, valores_periodo, valores_sql
from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]


def test_valores_padrao_da_entrega():
    valores = valores_sql()
    del valores["gold_parametros"]
    assert valores == {
        "consulta_inicio": "2022-01-01",
        "consulta_fim": "2022-12-31",
        "consulta_dia": "2022-01-15",
        "regra_distancia_minima": "0",
        "regra_valor_minimo": "0",
        "regra_duracao_min_segundos": "60",
        "regra_duracao_max_segundos": "10800",
        "regra_location_id_min": "1",
        "regra_location_id_max": "263",
    }


@pytest.mark.parametrize(
    ("inicio", "fim", "esperado"),
    [
        (date(2022, 1, 1), date(2022, 12, 1), ("2022-01-01", "2022-12-31")),
        (date(2020, 2, 1), date(2020, 2, 1), ("2020-02-01", "2020-02-29")),  # bissexto
        (date(2011, 1, 1), date(2026, 6, 1), ("2011-01-01", "2026-06-30")),
    ],
)
def test_periodo_das_consultas_em_meses_inteiros(inicio, fim, esperado):
    valores = valores_periodo(inicio, fim)
    assert (valores["consulta_inicio"], valores["consulta_fim"]) == esperado


def test_periodo_invertido():
    with pytest.raises(ParametrosInvalidos):
        valores_periodo(date(2022, 2, 1), date(2022, 1, 1))


@pytest.mark.parametrize("chave", sorted(PARAMETROS_GOLD))
def test_label_do_gold_muda_com_qualquer_parametro_da_regra(chave):
    resumo = valores_sql()["gold_parametros"]
    assert re.fullmatch(r"[0-9a-f]{12}", resumo)  # válido como label do BigQuery
    assert valores_sql()["gold_parametros"] == resumo
    assert valores_sql({**PARAMETROS_GOLD, chave: PARAMETROS_GOLD[chave] + 1})["gold_parametros"] != resumo


def test_label_do_gold_nao_depende_do_periodo(monkeypatch):
    resumo = valores_sql()["gold_parametros"]
    monkeypatch.setitem(parametros_gold.PARAMETROS_CONSULTA, "consulta_inicio", date(2011, 1, 1))
    assert valores_sql()["consulta_inicio"] == "2011-01-01"
    assert valores_sql()["gold_parametros"] == resumo


def test_migracao_so_troca_o_label_do_gold_montado_com_a_regra_atual():
    # O label antigo era o resumo de período (2022) + regra: com a regra de hoje, tem de dar o mesmo valor.
    antigo = {"gold_mes_inicio": "2022-01-01", "gold_mes_fim": "2022-12-01"} | {k: repr(v) for k, v in PARAMETROS_GOLD.items()}
    label_antigo = hashlib.sha256(json.dumps(antigo, sort_keys=True).encode()).hexdigest()[:12]
    sql = (RAIZ / "transformations/migracoes/gold_label_so_regra.sql").read_text(encoding="utf-8")
    assert f"option_value LIKE '%{label_antigo}%'" in sql
    assert "labels = [('parametros', '${gold_parametros}')]" in sql
    instrucoes = re.sub(r"--[^\n]*", "", sql)
    assert not re.search(r"\b(CREATE|INSERT|DELETE|MERGE|UPDATE|DROP|TRUNCATE)\b", instrucoes)
    assert instrucoes.index("ASSERT") < instrucoes.index("ALTER TABLE")


def test_numero_decimal_vira_literal():
    assert valores_sql({**PARAMETROS_GOLD, "regra_distancia_minima": 0.1})["regra_distancia_minima"] == "0.1"


@pytest.mark.parametrize(
    ("chave", "valor"),
    [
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
    sql = "WHERE x BETWEEN ${regra_location_id_min} AND ${regra_location_id_max} AND d >= DATE '${consulta_inicio}'"
    assert renderizar(sql, {}) == "WHERE x BETWEEN 1 AND 263 AND d >= DATE '2022-01-01'"


def test_renderizar_valores_tem_prioridade_sobre_os_parametros():
    assert renderizar("${regra_location_id_max}", {"regra_location_id_max": "265"}) == "265"
