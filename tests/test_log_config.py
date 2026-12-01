from dataclasses import fields
from datetime import date

import pytest

from ingestion.config import Config, ConfiguracaoInvalida
from ingestion.log import TAMANHO_MAXIMO_AVISOS, TAMANHO_MAXIMO_ERRO, ResultadoMes, Status, agora
from ingestion.meses import somar_meses


def test_resultado_mes_tem_as_colunas_do_log(colunas_ddl):
    colunas = [nome for nome, _ in colunas_ddl("transformations/ddl/bronze/log_execucoes.sql")]
    assert [f.name for f in fields(ResultadoMes)] == colunas


def test_registrar_falha_trunca_mensagem():
    resultado = ResultadoMes("e", date(2024, 1, 1), agora())
    resultado.registrar_falha(RuntimeError("x" * 5000))
    assert resultado.status is Status.FALHA
    assert resultado.mensagem_erro.startswith("RuntimeError: x")
    assert len(resultado.mensagem_erro) == TAMANHO_MAXIMO_ERRO


def test_registrar_avisos_junta_e_acrescenta():
    resultado = ResultadoMes("e", date(2026, 6, 1), agora(), status=Status.SUCESSO)
    resultado.registrar_avisos([])
    assert resultado.avisos is None
    resultado.registrar_avisos(["COLUNA_DESCONHECIDA: a (double)", ""])
    resultado.registrar_avisos(["TIPO_INCOMPATIVEL: b"])
    assert resultado.avisos == "COLUNA_DESCONHECIDA: a (double); TIPO_INCOMPATIVEL: b"
    assert resultado.status is Status.SUCESSO  # aviso não muda o status


def test_registrar_avisos_trunca():
    resultado = ResultadoMes("e", date(2026, 6, 1), agora())
    resultado.registrar_avisos(["x" * 5000])
    assert len(resultado.avisos) == TAMANHO_MAXIMO_AVISOS


def test_config_lista_variaveis_faltando():
    with pytest.raises(ConfiguracaoInvalida, match="GCS_BUCKET.*BQ_LOCATION"):
        Config.do_ambiente({"GCP_PROJECT_ID": "p", "BQ_DATASET_BRONZE": "b", "BQ_DATASET_SILVER": "s", "BQ_DATASET_GOLD": "g"})


@pytest.mark.parametrize(
    ("mes", "quantidade", "esperado"),
    [
        (date(2026, 1, 1), -2, date(2025, 11, 1)),
        (date(2026, 11, 30), -2, date(2026, 9, 1)),
        (date(2024, 12, 1), 1, date(2025, 1, 1)),
        (date(2024, 3, 1), 0, date(2024, 3, 1)),
    ],
)
def test_somar_meses(mes, quantidade, esperado):
    assert somar_meses(mes, quantidade) == esperado


def test_config_valores_sql():
    ambiente = {
        "GCP_PROJECT_ID": "p", "GCS_BUCKET": "b", "BQ_DATASET_BRONZE": "br",
        "BQ_DATASET_SILVER": "si", "BQ_DATASET_GOLD": "go", "BQ_LOCATION": "us-central1",
    }
    assert Config.do_ambiente(ambiente).valores_sql() == {"project": "p", "bronze": "br", "silver": "si", "gold": "go"}
