"""Coerência dos DDLs do bronze com o código que grava e lê essas tabelas."""

from pathlib import Path

from ingestion.schema_catalog import CAMPOS_CSV
from ingestion.silver_sql import COLUNAS_ZONA

RAIZ = Path(__file__).resolve().parents[1]


def test_catalogo_schemas_tem_os_campos_do_csv(colunas_ddl):
    assert [nome for nome, _ in colunas_ddl("transformations/ddl/bronze/catalogo_schemas.sql")] == list(CAMPOS_CSV)


def test_taxi_zone_lookup_tem_as_colunas_usadas_pela_silver(colunas_ddl):
    colunas = colunas_ddl("transformations/ddl/bronze/taxi_zone_lookup.sql")
    assert colunas == [("LocationID", "INT64")] + [(origem, "STRING") for _, origem in COLUNAS_ZONA]


def test_log_execucoes_tem_status_e_contagens(colunas_ddl):
    nomes = [nome for nome, _ in colunas_ddl("transformations/ddl/bronze/log_execucoes.sql")]
    assert nomes[:5] == ["execucao_id", "mes_referencia", "inicio", "fim", "status"]
    assert {"linhas_arquivo", "linhas_bronze", "linhas_silver", "linhas_descartadas", "mensagem_erro"} <= set(nomes)


def test_log_execucoes_acrescenta_avisos_em_tabela_existente(colunas_ddl):
    assert ("avisos", "STRING") in colunas_ddl("transformations/ddl/bronze/log_execucoes.sql")
    ddl = (RAIZ / "transformations/ddl/bronze/log_execucoes.sql").read_text(encoding="utf-8")
    assert "ADD COLUMN IF NOT EXISTS avisos STRING" in ddl
