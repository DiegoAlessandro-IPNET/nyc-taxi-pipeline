"""Testes do gerador bronze -> silver (sem acesso ao BigQuery)."""

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from ingestion import silver_sql as ss
from ingestion.meses import MesForaDoEscopo
from ingestion.schema_catalog import Coluna, EntradaCatalogo, carregar_csv
from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]
DDL_SILVER = "transformations/ddl/silver/yellow_trips.sql"
CATALOGO = RAIZ / "docs/schema/catalogo_schemas.csv"
VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}


def _entrada(mes: date, colunas: list[tuple[str, str]], versao: str = "v9") -> EntradaCatalogo:
    return EntradaCatalogo(
        mes_referencia=mes,
        arquivo=f"yellow_tripdata_{mes:%Y-%m}.parquet",
        linhas_arquivo=1,
        colunas=tuple(Coluna(n, t) for n, t in colunas),
        schema_hash="h",
        schema_version=versao,
        catalogado_em=datetime(2026, 11, 30, tzinfo=timezone.utc),
    )


@pytest.fixture(scope="module")
def catalogo() -> dict[str, EntradaCatalogo]:
    return {e.mes_referencia.isoformat()[:7]: e for e in carregar_csv(CATALOGO)}


# ---------------------------------------------------------------- coerência com DDL e catálogo


def test_colunas_do_insert_batem_com_o_ddl(colunas_ddl):
    assert [nome for nome, _ in colunas_ddl(DDL_SILVER)] == list(ss.COLUNAS_SILVER)


def test_tipos_do_mapeamento_batem_com_o_ddl(colunas_ddl):
    tipos_ddl = dict(colunas_ddl(DDL_SILVER))
    assert {c.nome: c.tipo for c in ss.COLUNAS_ORIGEM} == {c.nome: tipos_ddl[c.nome] for c in ss.COLUNAS_ORIGEM}


def test_catalogo_real_mapeia_todas_as_colunas(catalogo):
    for mes, entrada in catalogo.items():
        gerado = ss.gerar_sql_silver(entrada)
        assert gerado.ausentes == (), mes
        assert gerado.ignoradas == (), mes


def test_grafia_de_airport_fee_por_versao(catalogo):
    assert "SAFE_CAST(`airport_fee` AS FLOAT64) AS airport_fee" in ss.gerar_sql_silver(catalogo["2023-01"]).sql
    assert "SAFE_CAST(`Airport_fee` AS FLOAT64) AS airport_fee" in ss.gerar_sql_silver(catalogo["2024-01"]).sql


# ---------------------------------------------------------------- drift


def test_coluna_ausente_sem_dados_e_extra():
    entrada = _entrada(
        date(2015, 1, 1),
        [("VendorID", "int64"), ("airport_fee", "null"), ("pickup_latitude", "double")],
    )
    gerado = ss.gerar_sql_silver(entrada)
    assert "CAST(NULL AS FLOAT64) AS airport_fee" in gerado.sql  # tipo null = sem dados
    assert "CAST(NULL AS DATETIME) AS pickup_datetime" in gerado.sql
    assert "SAFE_CAST(`VendorID` AS INT64) AS vendor_id" in gerado.sql
    assert "airport_fee" in gerado.ausentes and "vendor_id" not in gerado.ausentes
    assert gerado.ignoradas == ("pickup_latitude",)
    assert "`pickup_latitude`" not in gerado.sql  # não entra no SELECT


def test_colunas_que_so_diferem_na_grafia_falham():
    entrada = _entrada(date(2024, 1, 1), [("airport_fee", "double"), ("Airport_fee", "double")])
    with pytest.raises(ValueError, match="grafia"):
        ss.gerar_sql_silver(entrada)


# ---------------------------------------------------------------- SQL do mês


def test_sql_do_mes_dezembro(catalogo):
    sql = ss.gerar_sql_silver(catalogo["2024-12"]).sql
    assert "FROM `${project}.${bronze}.yellow_trips_202412`" in sql
    assert "WHERE mes_referencia >= DATE '2024-12-01' AND mes_referencia < DATE '2025-01-01';" in sql
    assert "DATE '2024-12-01' AS mes_referencia" in sql
    assert "o.pickup_datetime < DATETIME '2024-12-01 00:00:00'" in sql
    assert "o.pickup_datetime >= DATETIME '2025-01-01 00:00:00'" in sql
    assert "'v2' AS schema_version" in sql


def test_sql_tem_transacao_com_rollback(catalogo):
    sql = ss.gerar_sql_silver(catalogo["2024-01"]).sql
    posicoes = [sql.index(t) for t in ("BEGIN TRANSACTION", "DELETE FROM", "INSERT INTO", "COMMIT TRANSACTION", "ROLLBACK TRANSACTION")]
    assert posicoes == sorted(posicoes)


def test_ordem_das_flags(catalogo):
    sql = ss.gerar_sql_silver(catalogo["2024-01"]).sql
    flags = ["SEM_LOCATION_ID", "FORA_DO_MES", "DROPOFF_ANTES_PICKUP", "DISTANCIA_ZERO", "VALOR_NEGATIVO"]
    posicoes = [sql.index(f"THEN '{f}'") for f in flags]
    assert posicoes == sorted(posicoes)
    for coluna in ss.COLUNAS_VALOR:
        assert f"o.{coluna} < 0" in sql


def test_colunas_em_usd_marcadas():
    # toda coluna FLOAT64 além da distância é valor em USD; esquecer o valor_usd tiraria ela do VALOR_NEGATIVO
    float64 = {c.nome for c in ss.COLUNAS_ORIGEM if c.tipo == "FLOAT64"} - {"trip_distance"}
    assert set(ss.COLUNAS_VALOR) == float64 and len(ss.COLUNAS_VALOR) == 9


def test_renderizado_sem_placeholders(catalogo):
    sql = renderizar(ss.gerar_sql_silver(catalogo["2024-01"]).sql, VALORES)
    assert "${" not in sql
    assert "INSERT INTO `p.s.yellow_trips`" in sql
    assert "FROM `p.b.taxi_zone_lookup`" in sql


def test_sql_contagem():
    sql = renderizar(ss.gerar_sql_contagem(date(2024, 1, 1)), VALORES)
    assert "FROM `p.s.yellow_trips`" in sql
    assert "WHERE mes_referencia >= DATE '2024-01-01' AND mes_referencia < DATE '2024-02-01'" in sql


# ---------------------------------------------------------------- CLI


def test_main_imprime_sql_renderizado(monkeypatch, capsys):
    for var, valor in {"GCP_PROJECT_ID": "p", "BQ_DATASET_BRONZE": "b", "BQ_DATASET_SILVER": "s"}.items():
        monkeypatch.setenv(var, valor)
    assert ss.main(["--mes", "2024-01", "--catalogo", str(CATALOGO)]) == 0
    assert "FROM `p.b.yellow_trips_202401`" in capsys.readouterr().out


def test_mes_antes_de_2011_recusado():
    with pytest.raises(MesForaDoEscopo, match="2011-01"):
        ss.gerar_sql_silver(_entrada(date(2010, 12, 1), [("VendorID", "int64")]))


def test_main_mes_antes_de_2011(caplog):
    assert ss.main(["--mes", "2010-12", "--catalogo", str(CATALOGO)]) == 1
    assert "fora do escopo" in caplog.text


def test_main_mes_fora_do_catalogo():
    assert ss.main(["--mes", "2030-01", "--catalogo", str(CATALOGO)]) == 1
