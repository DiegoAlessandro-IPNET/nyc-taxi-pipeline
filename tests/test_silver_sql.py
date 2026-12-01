"""Testes do gerador bronze -> silver (sem acesso ao BigQuery)."""

from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pytest

from ingestion import silver_sql as ss
from ingestion.meses import MesForaDoEscopo, formatar_mes, iterar_meses
from ingestion.schema_catalog import Coluna, EntradaCatalogo, carregar_csv, normalizar_nome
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


def test_ddl_acrescenta_colunas_novas_em_tabela_existente():
    ddl = (RAIZ / DDL_SILVER).read_text(encoding="utf-8")
    assert "ADD COLUMN IF NOT EXISTS cbd_congestion_fee FLOAT64" in ddl


# ---------------------------------------------------------------- catálogo real (2011-01..2026-09)

# Colunas que vêm vazias (tipo Arrow null) ou ainda não existiam em parte dos meses.
AUSENCIAS_CONHECIDAS = {"congestion_surcharge", "airport_fee", "improvement_surcharge", "cbd_congestion_fee"}


def test_catalogo_real_cobre_2011_em_diante_sem_buracos(catalogo):
    meses = sorted(catalogo)
    assert meses[0] == "2011-01"
    esperado = [formatar_mes(m) for m in iterar_meses(catalogo[meses[0]].mes_referencia, catalogo[meses[-1]].mes_referencia)]
    assert meses == esperado


def test_catalogo_real_versoes_em_ordem_cronologica(catalogo):
    # catálogo regenerado do zero em 01/12/2026: v1, v2... na ordem da primeira aparição
    primeira_aparicao = list(dict.fromkeys(catalogo[m].schema_version for m in sorted(catalogo)))
    assert primeira_aparicao == [f"v{i}" for i in range(1, len(primeira_aparicao) + 1)]


def test_catalogo_real_drift_conhecido(catalogo):
    # referência do drift de 2011-01 em diante: qualquer drift novo no catálogo quebra este teste
    for mes, entrada in catalogo.items():
        gerado = ss.gerar_sql_silver(entrada)
        assert gerado.incompativeis == (), mes
        assert gerado.desconhecidas == (("request_source",) if mes >= "2026-06" else ()), mes
        assert set(gerado.ausentes) <= AUSENCIAS_CONHECIDAS, mes
        assert ("cbd_congestion_fee" in gerado.ausentes) == (mes < "2025-01"), mes


def test_catalogo_real_tipos_arrow_conhecidos(catalogo):
    tipos = {c.tipo for e in catalogo.values() for c in e.colunas} - {ss.TIPO_ARROW_SEM_DADOS}
    assert {t: ss.tipo_bigquery(t) for t in tipos if ss.tipo_bigquery(t) is None} == {}


def test_request_source_de_2026_06_gera_aviso(catalogo):
    gerado = ss.gerar_sql_silver(catalogo["2026-06"])
    assert gerado.avisos == (
        "COLUNA_DESCONHECIDA: request_source (large_string) fica só no bronze (yellow_trips_202606)",
    )
    assert "`request_source`" not in gerado.sql


def test_mes_antigo_real_tipos_e_colunas_vazias(catalogo):
    sql = ss.gerar_sql_silver(catalogo["2015-01"]).sql
    assert "CAST(NULL AS FLOAT64) AS congestion_surcharge" in sql  # tipo null no Parquet
    assert "CAST(NULL AS FLOAT64) AS cbd_congestion_fee" in sql  # ainda não existia
    assert "SAFE_CAST(`PULocationID` AS INT64) AS pu_location_id" in sql


def test_grafia_de_airport_fee_por_versao(catalogo):
    assert "SAFE_CAST(`airport_fee` AS FLOAT64) AS airport_fee" in ss.gerar_sql_silver(catalogo["2023-01"]).sql
    assert "SAFE_CAST(`Airport_fee` AS FLOAT64) AS airport_fee" in ss.gerar_sql_silver(catalogo["2024-01"]).sql


# ---------------------------------------------------------------- drift


def test_coluna_ausente_sem_dados_e_desconhecida():
    entrada = _entrada(
        date(2015, 1, 1),
        [("VendorID", "int64"), ("airport_fee", "null"), ("pickup_latitude", "double")],
    )
    gerado = ss.gerar_sql_silver(entrada)
    assert "CAST(NULL AS FLOAT64) AS airport_fee" in gerado.sql  # tipo null = sem dados
    assert "CAST(NULL AS DATETIME) AS pickup_datetime" in gerado.sql
    assert "SAFE_CAST(`VendorID` AS INT64) AS vendor_id" in gerado.sql
    assert "airport_fee" in gerado.ausentes and "vendor_id" not in gerado.ausentes
    assert gerado.desconhecidas == ("pickup_latitude",)
    assert gerado.avisos == ("COLUNA_DESCONHECIDA: pickup_latitude (double) fica só no bronze (yellow_trips_201501)",)
    assert "`pickup_latitude`" not in gerado.sql  # não entra no SELECT


def test_ausente_nao_gera_aviso():
    gerado = ss.gerar_sql_silver(_entrada(date(2015, 1, 1), [("VendorID", "int64"), ("airport_fee", "null")]))
    assert gerado.avisos == ()


@pytest.mark.parametrize(
    "colunas",
    [
        [("airport_fee", "double"), ("Airport_fee", "double")],  # só a grafia muda
        [("RatecodeID", "int64"), ("ratecode_id", "double")],  # nome TLC + nome silver
    ],
)
def test_duas_origens_na_mesma_coluna_falham(colunas):
    with pytest.raises(ValueError, match="mesma coluna da silver"):
        ss.gerar_sql_silver(_entrada(date(2024, 1, 1), colunas))


# ---------------------------------------------------------------- nomes e sinônimos


@pytest.mark.parametrize(
    ("nome", "esperado"),
    [
        ("Airport_fee", "airportfee"),
        ("airport_fee", "airportfee"),
        ("AIRPORT FEE", "airportfee"),
        ("VendorID", "vendorid"),
        (" tpep_pickup_datetime ", "tpeppickupdatetime"),
    ],
)
def test_normalizar_nome(nome, esperado):
    assert normalizar_nome(nome) == esperado


def test_sinonimos_cobrem_nome_silver_e_nome_tlc():
    for alvo in ss.COLUNAS_ORIGEM:
        assert ss.SINONIMOS[normalizar_nome(alvo.nome)] == alvo.nome
        assert ss.SINONIMOS[normalizar_nome(alvo.origem)] == alvo.nome


def test_sinonimo_em_conflito_falha():
    colunas = (
        ss.ColunaAlvo("extra", "FLOAT64", "extra"),
        ss.ColunaAlvo("improvement_surcharge", "FLOAT64", "improvement_surcharge", sinonimos=("Extra",)),
    )
    with pytest.raises(ValueError, match="levaria a 'extra' e a 'improvement_surcharge'"):
        ss.montar_sinonimos(colunas)


def test_sinonimo_explicito_e_nome_silver_casam(monkeypatch):
    colunas = (ss.ColunaAlvo("fare_amount", "FLOAT64", "fare_amount", sinonimos=("Fare_Amt",)),)
    monkeypatch.setattr(ss, "SINONIMOS", {**ss.SINONIMOS, **ss.montar_sinonimos(colunas)})
    gerado = ss.gerar_sql_silver(
        _entrada(date(2024, 1, 1), [("Fare_Amt", "double"), ("vendor_id", "int64"), ("PICKUP_DATETIME", "timestamp[us]")])
    )
    assert "SAFE_CAST(`Fare_Amt` AS FLOAT64) AS fare_amount" in gerado.sql
    assert "SAFE_CAST(`vendor_id` AS INT64) AS vendor_id" in gerado.sql
    assert "SAFE_CAST(`PICKUP_DATETIME` AS DATETIME) AS pickup_datetime" in gerado.sql
    assert gerado.desconhecidas == ()


def test_nome_mapeado_com_caractere_inesperado_falha():
    with pytest.raises(ValueError, match="nome de coluna inesperado"):
        ss.gerar_sql_silver(_entrada(date(2024, 1, 1), [("Vendor`ID", "int64")]))


def test_desconhecida_com_nome_estranho_nao_quebra_o_sql():
    gerado = ss.gerar_sql_silver(_entrada(date(2024, 1, 1), [("x\nDROP TABLE t", "int64")]))
    assert gerado.avisos == ("COLUNA_DESCONHECIDA: x?DROP TABLE t (int64) fica só no bronze (yellow_trips_202401)",)
    assert "\nDROP" not in gerado.sql


# ---------------------------------------------------------------- tipos


@pytest.mark.parametrize(
    ("tipo", "esperado"),
    [
        (pa.int32(), "INT64"),
        (pa.int64(), "INT64"),
        (pa.float32(), "FLOAT64"),
        (pa.float64(), "FLOAT64"),
        (pa.string(), "STRING"),
        (pa.large_string(), "STRING"),
        (pa.timestamp("us"), "TIMESTAMP"),
        (pa.timestamp("ns", tz="UTC"), "TIMESTAMP"),
        (pa.date32(), "DATE"),
        (pa.bool_(), "BOOL"),
        (pa.decimal128(10, 2), "NUMERIC"),
        (pa.dictionary(pa.int32(), pa.string()), "STRING"),
        (pa.list_(pa.int64()), None),
        (pa.struct([("a", pa.int64())]), None),
    ],
)
def test_tipo_bigquery(tipo, esperado):
    assert ss.tipo_bigquery(str(tipo)) == esperado


def test_conversoes_cobrem_todos_os_tipos_alvo():
    assert {c.tipo for c in ss.COLUNAS_ORIGEM} <= set(ss.CONVERSOES)


def test_tipo_divergente_usa_safe_cast():
    gerado = ss.gerar_sql_silver(
        _entrada(
            date(2024, 1, 1),
            [
                ("passenger_count", "double"),
                ("trip_distance", "string"),
                ("VendorID", "int32"),
                ("store_and_fwd_flag", "large_string"),
                ("tpep_pickup_datetime", "string"),
            ],
        )
    )
    for trecho in (
        "SAFE_CAST(`passenger_count` AS INT64) AS passenger_count",
        "SAFE_CAST(`trip_distance` AS FLOAT64) AS trip_distance",
        "SAFE_CAST(`VendorID` AS INT64) AS vendor_id",
        "SAFE_CAST(`store_and_fwd_flag` AS STRING) AS store_and_fwd_flag",
        "SAFE_CAST(`tpep_pickup_datetime` AS DATETIME) AS pickup_datetime",
    ):
        assert trecho in gerado.sql
    assert gerado.incompativeis == () and gerado.avisos == ()


@pytest.mark.parametrize(
    ("coluna", "tipo", "alvo"),
    [
        ("tpep_pickup_datetime", "int64", "pickup_datetime"),  # INT64 -> DATETIME não existe
        ("fare_amount", "timestamp[us]", "fare_amount"),  # TIMESTAMP -> FLOAT64 não existe
        ("VendorID", "list<item: int64>", "vendor_id"),  # tipo Arrow desconhecido
    ],
)
def test_tipo_incompativel_vira_null_com_aviso(coluna, tipo, alvo):
    gerado = ss.gerar_sql_silver(_entrada(date(2024, 1, 1), [(coluna, tipo)]))
    tipo_alvo = next(c.tipo for c in ss.COLUNAS_ORIGEM if c.nome == alvo)
    assert f"CAST(NULL AS {tipo_alvo}) AS {alvo}" in gerado.sql
    assert f"`{coluna}`" not in gerado.sql
    assert gerado.incompativeis == (alvo,)
    assert gerado.avisos == (f"TIPO_INCOMPATIVEL: {coluna} ({tipo}) não converte para {tipo_alvo}; {alvo} fica NULL",)


# ---------------------------------------------------------------- SQL do mês


def test_sql_do_mes_dezembro(catalogo):
    sql = ss.gerar_sql_silver(catalogo["2024-12"]).sql
    assert "FROM `${project}.${bronze}.yellow_trips_202412`" in sql
    assert "WHERE mes_referencia >= DATE '2024-12-01' AND mes_referencia < DATE '2025-01-01';" in sql
    assert "DATE '2024-12-01' AS mes_referencia" in sql
    assert "o.pickup_datetime < DATETIME '2024-12-01 00:00:00'" in sql
    assert "o.pickup_datetime >= DATETIME '2025-01-01 00:00:00'" in sql
    assert f"'{catalogo['2024-12'].schema_version}' AS schema_version" in sql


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
    assert set(ss.COLUNAS_VALOR) == float64 and len(ss.COLUNAS_VALOR) == 10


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
