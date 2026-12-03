"""O pipeline inteiro (ingestion.main) com o schema de cada época, sem GCP.

Os arquivos têm o schema real do catálogo (nomes e tipos Arrow, inclusive `null`) e poucas
linhas. O BigQuery local recusa no load o que a documentação não lista (ver gcp_local).
"""

from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.api_core.exceptions import BadRequest

from ingestion import main as m
from ingestion.meses import formatar_mes, nome_arquivo, tabela_bronze
from ingestion.schema_catalog import carregar_csv, versoes_do_catalogo
from ingestion.silver_sql import COLUNAS_ORIGEM
from tests.gcp_local import montar_pipeline, tipos_do_load
from tests.motor_local import CONSULTAS, mesmas_linhas

RAIZ = Path(__file__).resolve().parents[1]
CATALOGO = sorted(carregar_csv(RAIZ / "docs/schema/catalogo_schemas.csv"), key=lambda e: e.mes_referencia)
PRIMEIRO_DA_VERSAO = {e.schema_version: e for e in reversed(CATALOGO)}
VERSOES = sorted(PRIMEIRO_DA_VERSAO, key=lambda v: int(v[1:]))

TIPOS = {"int32": pa.int32(), "int64": pa.int64(), "double": pa.float64(), "string": pa.string(),
         "large_string": pa.large_string(), "timestamp[us]": pa.timestamp("us"), "null": pa.null()}
LINHAS = 4


def schema_arrow(entrada):
    return pa.schema([(c.nome, TIPOS[c.tipo]) for c in entrada.colunas])


def gravar_parquet(entrada, destino):
    """Parquet com o schema do mês: 3 corridas válidas e 1 com distância e total zerados."""
    inicio = datetime(entrada.mes_referencia.year, entrada.mes_referencia.month, 10, 12)
    valores = {"tpep_pickup_datetime": [inicio] * LINHAS, "tpep_dropoff_datetime": [inicio.replace(minute=20)] * LINHAS,
               "PULocationID": [1, 2, 1, 2], "DOLocationID": [2, 1, 2, 1], "store_and_fwd_flag": ["N", "Y", None, "N"],
               "payment_type": [1, 2, 1, 0], "passenger_count": [1, None, 3, 2], "trip_distance": [1.5, 2.5, 3.5, 0.0],
               "total_amount": [10.5, 20.25, 30.0, 0.0]}
    padrao = {"int32": 1, "int64": 1, "double": 0.5, "large_string": "x", "string": "x", "null": None}
    schema = schema_arrow(entrada)
    colunas = [pa.array(valores[c.name] if c.name in valores else [padrao[str(c.type)]] * LINHAS, type=c.type) for c in schema]
    pq.write_table(pa.table(colunas, schema=schema), destino)


@pytest.fixture
def pipeline(monkeypatch, tmp_path):
    """Roda `ingestion.main` de verdade; só a rede e os clientes do GCP são locais."""
    origem = tmp_path / "tlc"
    origem.mkdir()
    (origem / "taxi_zone_lookup.csv").write_text(
        'LocationID,Borough,Zone,service_zone\n1,EWR,Newark Airport,EWR\n2,Queens,"Jamaica Bay",Boro Zone\n', encoding="utf-8")
    bq = montar_pipeline(monkeypatch, tmp_path, origem, versoes_do_catalogo(CATALOGO))

    def rodar(*entradas, opcoes=()):
        for entrada in entradas:
            gravar_parquet(entrada, origem / entrada.arquivo)
        mes = [formatar_mes(e.mes_referencia) for e in entradas]
        return m.main(["--start", mes[0], "--end", mes[-1], *opcoes])

    rodar.bq, rodar.gcs, rodar.motor, rodar.origem = bq, bq.gcs, bq.motor, origem
    return rodar


# ---------------------------------------------------------------- todos os meses do catálogo


def test_toda_versao_do_catalogo_tem_tipos_conhecidos():
    assert len(CATALOGO) >= 189 and {c.tipo for e in CATALOGO for c in e.colunas} <= set(TIPOS)


@pytest.mark.parametrize("versao", ["v2", "v3", "v4", "v5", "v6"])
def test_o_parquet_da_tlc_com_coluna_vazia_esta_fora_da_tabela_do_bigquery(versao, tmp_path):
    arquivo = tmp_path / "a.parquet"
    gravar_parquet(PRIMEIRO_DA_VERSAO[versao], arquivo)
    with pytest.raises(BadRequest, match="INT32 . Null"):
        tipos_do_load(arquivo)


# ---------------------------------------------------------------- pipeline por época


@pytest.mark.parametrize("versao", VERSOES)
def test_pipeline_carrega_o_schema_de_cada_epoca(pipeline, versao):
    entrada = PRIMEIRO_DA_VERSAO[versao]
    mes, bq, con = entrada.mes_referencia, pipeline.bq, pipeline.motor.con

    assert pipeline(entrada) == 0
    [log] = bq.logs
    assert log["status"] == "SUCESSO", log["mensagem_erro"]
    assert log["linhas_arquivo"] == log["linhas_bronze"] == log["linhas_silver"] == LINHAS
    avisos = log["avisos"] or ""
    assert ("request_source" in avisos) == (versao == "v10") and "TIPO_INCOMPATIVEL" not in avisos

    # bronze: todas as colunas do arquivo, com o nome original e na ordem
    assert list(bq.tipos_bronze[tabela_bronze(mes)]) == [c.nome for c in entrada.colunas]
    # catálogo: o schema original da TLC, com os tipos `null`
    assert bq.catalogo[mes]["schema_version"] == versao
    assert [(c["nome"], c["tipo"]) for c in bq.catalogo[mes]["colunas"]] == [(c.nome, c.tipo) for c in entrada.colunas]
    # silver: coluna vazia ou ausente = NULL; as outras, com valor
    vazias = {c.nome.lower() for c in entrada.colunas if c.tipo == "null"}
    presentes = {c.nome.lower() for c in entrada.colunas}
    for alvo in COLUNAS_ORIGEM:
        [(preenchidas,)] = con.execute(f"SELECT COUNT({alvo.nome}) FROM p.s.yellow_trips").fetchall()
        assert (preenchidas > 0) == (alvo.origem.lower() in presentes - vazias), alvo.nome
    assert con.execute("SELECT DISTINCT schema_version FROM p.s.yellow_trips").fetchall() == [(versao,)]
    # gold e consumo: iguais à silver
    consumo, silver = pipeline.motor.respostas(mes, mes), pipeline.motor.respostas(mes, mes, silver=True)
    assert all(mesmas_linhas(consumo[c], silver[c]) for c in CONSULTAS)
    assert consumo["q4_corridas_invalidas.sql"][0][0] == 1


def test_meses_de_schemas_diferentes_na_mesma_execucao_e_rerun(pipeline):
    # 2018-07..2018-10: v5, v5, v6, v5
    entradas = [e for e in CATALOGO if date(2018, 7, 1) <= e.mes_referencia <= date(2018, 10, 1)]
    assert [e.schema_version for e in entradas] == ["v5", "v5", "v6", "v5"]
    totais = []
    for _ in range(2):
        assert pipeline(*entradas) == 0
        totais.append(pipeline.motor.con.execute(
            "SELECT (SELECT COUNT(*) FROM p.s.yellow_trips), (SELECT SUM(corridas) FROM p.g.agg_corridas_dia)").fetchone())
    assert totais == [(4 * LINHAS, 4 * LINHAS)] * 2
    # raw/ fica com o arquivo da TLC, byte a byte, e nada além dele e das zonas
    assert pipeline.gcs.objetos() == sorted(
        ["raw/taxi_zone_lookup/taxi_zone_lookup.csv",
         *(f"raw/ano=2018/mes={e.mes_referencia.month:02d}/{e.arquivo}" for e in entradas)])
    for e in entradas:
        objeto = pipeline.gcs.pasta / f"balde/raw/ano=2018/mes={e.mes_referencia.month:02d}/{e.arquivo}"
        assert objeto.read_bytes() == (pipeline.origem / nome_arquivo(e.mes_referencia)).read_bytes()


# ---------------------------------------------------------------- cópia de carga


def _entrada(mes):
    [entrada] = [e for e in CATALOGO if e.mes_referencia == mes]
    return entrada


V6, V7 = _entrada(date(2019, 1, 1)), _entrada(date(2022, 1, 1))


@pytest.mark.parametrize("versao", VERSOES)
def test_o_que_vai_para_o_load_esta_sempre_na_tabela_do_bigquery(pipeline, versao):
    entrada = PRIMEIRO_DA_VERSAO[versao]
    vazia = any(c.tipo == "null" for c in entrada.colunas)
    assert pipeline(entrada) == 0
    [uri] = pipeline.bq.uris
    assert uri.startswith("gs://balde/carga/" if vazia else "gs://balde/raw/")
    # a cópia some depois do load; sem coluna vazia, nem chega a existir
    assert not any(o.startswith("carga/") for o in pipeline.gcs.objetos())
    assert any(o.startswith("carga/") for o in pipeline.gcs.tocados) == vazia
    vazias = {c.nome for c in entrada.colunas if c.tipo == "null"}
    tipos = pipeline.bq.tipos_bronze[tabela_bronze(entrada.mes_referencia)]
    assert {c for c in vazias if tipos[c] == "INT64"} == vazias  # INT32 comum = INT64 no BigQuery


def test_mes_com_coluna_vazia_nao_mexe_no_que_ja_estava_carregado(pipeline):
    con = pipeline.motor.con
    def retrato():
        return [con.execute(f"SELECT * FROM p.{tabela} WHERE mes_referencia = DATE '2022-01-01' ORDER BY ALL").fetchall()
                for tabela in ("s.yellow_trips", "g.agg_corridas_dia")] + [
                con.execute(f"DESCRIBE p.{tabela}").fetchall()
                for tabela in ("b.yellow_trips_202201", "s.yellow_trips", "g.agg_corridas_dia")] + [
                pipeline.motor.respostas(date(2022, 1, 1), date(2022, 12, 1))]
    assert pipeline(V7) == 0
    antes = retrato()  # inclui carregado_em: nenhuma linha de 2022 é regravada
    assert pipeline(V6) == 0
    assert retrato() == antes
    assert con.execute("SELECT COUNT(DISTINCT mes_referencia) FROM p.s.yellow_trips").fetchone() == (2,)


def test_skip_bigquery_nao_faz_copia(pipeline):
    assert pipeline(V6, opcoes=["--skip-bigquery"]) == 0
    assert not any(o.startswith("carga/") for o in pipeline.gcs.tocados)


def test_copia_apagada_mesmo_se_o_load_falhar(pipeline, monkeypatch):
    def falha(*_, **__):
        raise RuntimeError("load recusado")
    monkeypatch.setattr(m.bq, "carregar_bronze", falha)
    assert pipeline(V6) == 1
    assert pipeline.bq.logs[0]["status"] == "FALHA"
    assert not any(o.startswith("carga/") for o in pipeline.gcs.objetos())


def test_copia_que_nao_sai_vira_aviso_e_o_mes_nao_falha(pipeline, monkeypatch, caplog):
    def falha(*_):
        raise RuntimeError("sem permissão")
    monkeypatch.setattr(m, "apagar", falha)
    assert pipeline(V6) == 0
    assert pipeline.bq.logs[0]["status"] == "SUCESSO"
    assert "carga/ano=2019/mes=01" in caplog.text and "não foi apagado" in caplog.text
