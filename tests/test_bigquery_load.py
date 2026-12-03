"""Testes da carga no BigQuery com um cliente falso (sem GCP)."""

import json
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ingestion import bigquery_load as bl
from ingestion.config import Config
from ingestion.gold_sql import COLUNAS_GOLD, TABELAS_CONSUMO
from ingestion.log import ResultadoMes, Status
from ingestion.parametros_gold import PARAMETROS_GOLD, valores_sql
from ingestion.schema_catalog import Coluna, EntradaCatalogo, gravar_csv

CONFIG = Config(
    projeto="p", bucket="b", dataset_bronze="br", dataset_silver="si", dataset_gold="go", localizacao="us-central1"
)


class JobFalso:
    def __init__(self, linhas=(), output_rows=None):
        self._linhas = list(linhas)
        self.output_rows = output_rows
        self.total_bytes_billed = 10 * 1024**2

    def result(self):
        return iter(self._linhas)


class ClienteFalso:
    """Guarda as chamadas; `respostas` mapeia um trecho do SQL às linhas devolvidas."""

    def __init__(self, respostas=None, expiracao_insiste=False):
        self.respostas = respostas or {}
        self.consultas = []
        self.loads = []
        self.jsons = []
        self.atualizadas = []
        self.tabelas = {}
        self.expiracao_insiste = expiracao_insiste

    def get_table(self, destino):
        return self.tabelas.setdefault(destino, SimpleNamespace(expires=None, schema=[bigquery.SchemaField("coluna", "STRING")]))

    def update_table(self, tabela, campos):
        self.atualizadas.append(campos)
        if self.expiracao_insiste:
            tabela.expires = datetime(2027, 1, 1, tzinfo=timezone.utc)

    def query(self, sql, job_config=None, location=None):
        self.consultas.append((sql, job_config, location))
        linhas = next((v for trecho, v in self.respostas.items() if trecho in sql), [])
        return JobFalso(linhas)

    def load_table_from_uri(self, origem, destino, job_config=None, location=None):
        self.loads.append((origem, destino, job_config, location))
        return JobFalso(output_rows=42)

    def load_table_from_json(self, linhas, destino, job_config=None, location=None):
        self.jsons.append((linhas, destino, job_config, location))
        return JobFalso()


def _entrada(mes=date(2022, 1, 1), schema_hash="h7", versao="v7"):
    return EntradaCatalogo(
        mes_referencia=mes,
        arquivo=f"yellow_tripdata_{mes:%Y-%m}.parquet",
        linhas_arquivo=2463931,
        colunas=(Coluna("VendorID", "int64"), Coluna("airport_fee", "double")),
        schema_hash=schema_hash,
        schema_version=versao,
        catalogado_em=datetime(2026, 12, 1, 12, tzinfo=timezone.utc),
    )


# ---------------------------------------------------------------- bronze e zonas


def test_carregar_bronze_parquet_write_truncate():
    cliente = ClienteFalso()
    assert bl.carregar_bronze(cliente, CONFIG, date(2022, 1, 1)) == 42
    [(origem, destino, job_config, local)] = cliente.loads
    assert origem == "gs://b/raw/ano=2022/mes=01/yellow_tripdata_2022-01.parquet"
    assert destino == "p.br.yellow_trips_202201"
    assert job_config.source_format == bigquery.SourceFormat.PARQUET
    assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    assert local == "us-central1"
    assert cliente.atualizadas == []  # sem expiração, nada a mudar


def test_carregar_bronze_remove_expiracao():
    cliente = ClienteFalso()
    cliente.tabelas["p.br.yellow_trips_202201"] = SimpleNamespace(expires=datetime(2027, 1, 1), schema=[])
    bl.carregar_bronze(cliente, CONFIG, date(2022, 1, 1))
    assert cliente.atualizadas == [["expires"]]
    assert cliente.tabelas["p.br.yellow_trips_202201"].expires is None


def test_expiracao_que_nao_sai_falha():
    cliente = ClienteFalso(expiracao_insiste=True)
    cliente.tabelas["p.br.yellow_trips_202201"] = SimpleNamespace(expires=datetime(2027, 1, 1), schema=[])
    with pytest.raises(bl.ExpiracaoNaTabela, match="sandbox"):
        bl.carregar_bronze(cliente, CONFIG, date(2022, 1, 1))


def test_carregar_zonas_csv_com_schema_da_tabela():
    cliente = ClienteFalso()
    bl.carregar_zonas(cliente, CONFIG)
    [(origem, destino, job_config, _)] = cliente.loads
    assert origem == "gs://b/raw/taxi_zone_lookup/taxi_zone_lookup.csv"
    assert destino == "p.br.taxi_zone_lookup"
    assert job_config.source_format == bigquery.SourceFormat.CSV
    assert job_config.skip_leading_rows == 1
    assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    assert job_config.schema == cliente.tabelas["p.br.taxi_zone_lookup"].schema


# ---------------------------------------------------------------- consultas


def test_executar_renderiza_e_poe_teto_de_bytes():
    cliente = ClienteFalso()
    bl.executar(cliente, CONFIG, "SELECT 1 FROM `${project}.${silver}.t`", "teste", teto_bytes=123)
    [(sql, job_config, local)] = cliente.consultas
    assert sql == "SELECT 1 FROM `p.si.t`"
    assert job_config.maximum_bytes_billed == 123
    assert local == "us-central1"


def test_contar_silver():
    cliente = ClienteFalso({"linhas_descartadas": [{"linhas_silver": 10, "linhas_descartadas": 2}]})
    assert bl.contar_silver(cliente, CONFIG, date(2022, 1, 1)) == (10, 2)
    assert "DATE '2022-01-01'" in cliente.consultas[0][0]


def test_reconstruir_gold_com_teto_maior():
    cliente = ClienteFalso()
    bl.reconstruir_gold(cliente, CONFIG)
    [(sql, job_config, _)] = cliente.consultas
    assert "CREATE OR REPLACE TABLE `p.go.agg_corridas_dia`" in sql
    assert "FROM `p.si.yellow_trips`" in sql
    assert job_config.maximum_bytes_billed == bl.TETO_BYTES_GOLD


GOLD = "p.go.agg_corridas_dia"
JAN, FEV = date(2022, 1, 1), date(2022, 2, 1)
OUTRA_REGRA = valores_sql({**PARAMETROS_GOLD, "regra_duracao_min_segundos": 61})["gold_parametros"]


def _gold(colunas=COLUNAS_GOLD, labels=None):
    labels = {"parametros": valores_sql()["gold_parametros"]} if labels is None else labels
    return SimpleNamespace(expires=None, schema=[bigquery.SchemaField(c, "STRING") for c in colunas], labels=labels)


def test_atualizar_gold_roda_so_o_incremental_dos_meses():
    cliente = ClienteFalso()
    cliente.tabelas[GOLD] = _gold()
    assert bl.atualizar_gold(cliente, CONFIG, [FEV, JAN]) == [JAN, FEV]
    [(sql, job_config, local)] = cliente.consultas
    assert f"DELETE FROM `{GOLD}`" in sql and f"INSERT INTO `{GOLD}`" in sql
    assert "CREATE OR REPLACE" not in sql
    assert job_config.maximum_bytes_billed == bl.TETO_BYTES_GOLD and local == "us-central1"


def test_atualizar_gold_aceita_qualquer_mes_do_escopo():
    cliente = ClienteFalso()
    cliente.tabelas[GOLD] = _gold()
    meses = [date(2011, 1, 1), date(2019, 1, 1), JAN, date(2026, 6, 1)]
    assert bl.atualizar_gold(cliente, CONFIG, meses) == meses
    [(sql, _, _)] = cliente.consultas
    assert sql.count("IN (DATE '2011-01-01', DATE '2019-01-01', DATE '2022-01-01', DATE '2026-06-01')") == 2


@pytest.mark.parametrize("meses", [[], [date(2010, 12, 1)], [JAN, date(2009, 1, 1)]])
def test_atualizar_gold_recusa_lista_vazia_e_2009_2010_sem_consultar(meses):
    cliente = ClienteFalso()
    with pytest.raises(ValueError):
        bl.atualizar_gold(cliente, CONFIG, meses)
    assert cliente.consultas == [] and cliente.tabelas == {}


@pytest.mark.parametrize(
    ("tabela", "mensagem"),
    [
        (_gold(colunas=COLUNAS_GOLD[1:]), r"outro schema \(\['mes_referencia'\]\)"),  # gold antigo, sem mês
        (_gold(colunas=COLUNAS_GOLD[::-1]), "ordem diferente"),
        (_gold(labels={}), "outra regra"),
        (_gold(labels={"parametros": "225c0b6e16f7"}), "outra regra"),  # label antigo, antes da migração
        (_gold(labels={"parametros": OUTRA_REGRA}), "outra regra"),
    ],
)
def test_atualizar_gold_recusa_tabela_incompativel_sem_escrever(tabela, mensagem):
    cliente = ClienteFalso()
    cliente.tabelas[GOLD] = tabela
    with pytest.raises(bl.GoldIncompativel, match=mensagem) as erro:
        bl.atualizar_gold(cliente, CONFIG, [JAN])
    assert "--gold-completo" in str(erro.value)
    assert cliente.consultas == []


def test_atualizar_gold_sem_tabela():
    class SemTabela(ClienteFalso):
        def get_table(self, destino):
            raise NotFound(destino)

    cliente = SemTabela()
    with pytest.raises(bl.GoldIncompativel, match="não existe"):
        bl.atualizar_gold(cliente, CONFIG, [JAN])
    assert cliente.consultas == []


def test_gold_completo_grava_o_label_que_o_incremental_confere():
    cliente = ClienteFalso()
    bl.reconstruir_gold(cliente, CONFIG)
    assert f"labels = [('parametros', '{valores_sql()['gold_parametros']}')]" in cliente.consultas[0][0]


def test_atualizar_consumo_troca_as_quatro_tabelas_na_ordem():
    cliente = ClienteFalso()
    cliente.tabelas[GOLD] = _gold()
    bl.atualizar_consumo(cliente, CONFIG)
    assert len(cliente.consultas) == len(TABELAS_CONSUMO) == 4
    for tabela, (sql, job_config, local) in zip(TABELAS_CONSUMO, cliente.consultas, strict=True):
        assert f"CREATE OR REPLACE TABLE `p.go.{tabela}`" in sql
        assert job_config.maximum_bytes_billed == bl.TETO_BYTES_PADRAO and local == "us-central1"


def test_atualizar_consumo_recusa_gold_com_outra_regra():
    cliente = ClienteFalso()
    cliente.tabelas[GOLD] = _gold(labels={"parametros": OUTRA_REGRA})
    with pytest.raises(bl.GoldIncompativel):
        bl.atualizar_consumo(cliente, CONFIG)
    assert cliente.consultas == []


@pytest.mark.parametrize(
    ("argv", "codigo", "consultas"),
    [
        (["--atualizar-gold", "2022-01"], 0, 1 + len(TABELAS_CONSUMO)),  # o consumo não fica defasado
        (["--atualizar-gold", "2019-01", "2026-06"], 0, 1 + len(TABELAS_CONSUMO)),
        (["--atualizar-gold", "2010-12"], 1, 0),
        (["--atualizar-consumo"], 0, len(TABELAS_CONSUMO)),
    ],
)
def test_cli_atualizar_gold_e_consumo(monkeypatch, argv, codigo, consultas):
    cliente = ClienteFalso()
    cliente.tabelas[GOLD] = _gold()
    monkeypatch.setattr(bl.Config, "do_ambiente", classmethod(lambda cls: CONFIG))
    monkeypatch.setattr(bl.bigquery, "Client", lambda project, location: cliente)
    assert bl.main(argv) == codigo
    assert len(cliente.consultas) == consultas


# ---------------------------------------------------------------- catálogo


def test_versoes_conhecidas():
    cliente = ClienteFalso({"schema_version": [{"schema_hash": "h1", "schema_version": "v1"}]})
    assert bl.versoes_conhecidas(cliente, CONFIG) == {"h1": "v1"}


@pytest.mark.parametrize(
    "pares",
    [
        [("h1", "v1"), ("h1", "v2")],  # hash com duas versões
        [("h1", "v1"), ("h2", "v1")],  # versão com dois hashes
    ],
)
def test_versoes_inconsistentes(pares):
    with pytest.raises(bl.CatalogoInconsistente):
        bl._mapa_de_versoes(pares)


def test_gravar_catalogo_merge_com_parametros():
    cliente = ClienteFalso()
    bl.gravar_catalogo(cliente, CONFIG, [_entrada()])
    [(sql, job_config, _)] = cliente.consultas
    assert sql.startswith("MERGE `p.br.catalogo_schemas` AS alvo")
    assert "JSON_VALUE(c, '$.nome')" in sql  # $$ do template vira $
    [parametro] = job_config.query_parameters
    [estrutura] = parametro.values
    assert estrutura.struct_values["mes_referencia"] == date(2022, 1, 1)
    assert estrutura.struct_values["schema_version"] == "v7"
    assert estrutura.struct_values["n_colunas"] == 2
    assert json.loads(estrutura.struct_values["colunas_json"]) == [
        {"nome": "VendorID", "tipo": "int64"},
        {"nome": "airport_fee", "tipo": "double"},
    ]


def test_gravar_catalogo_recusa_mes_repetido():
    with pytest.raises(ValueError, match="repetido"):
        bl.gravar_catalogo(ClienteFalso(), CONFIG, [_entrada(), _entrada()])


def test_semear_catalogo(tmp_path):
    csv = tmp_path / "catalogo.csv"
    gravar_csv(csv, [_entrada(date(2022, 1, 1)), _entrada(date(2022, 2, 1))])
    cliente = ClienteFalso({"SELECT DISTINCT": [{"schema_hash": "h7", "schema_version": "v7"}]})
    assert bl.semear_catalogo(cliente, CONFIG, csv) == 2
    assert len(cliente.consultas[-1][1].query_parameters[0].values) == 2


def test_semear_catalogo_recusa_versao_divergente(tmp_path):
    csv = tmp_path / "catalogo.csv"
    gravar_csv(csv, [_entrada()])
    cliente = ClienteFalso({"SELECT DISTINCT": [{"schema_hash": "h7", "schema_version": "v1"}]})
    with pytest.raises(bl.CatalogoInconsistente):
        bl.semear_catalogo(cliente, CONFIG, csv)
    assert not any(sql.startswith("MERGE") for sql, _, _ in cliente.consultas)


# ---------------------------------------------------------------- log


def test_gravar_log_append_json():
    resultado = ResultadoMes(
        execucao_id="e1",
        mes_referencia=date(2022, 1, 1),
        inicio=datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc),
        fim=datetime(2026, 12, 1, 12, 5, tzinfo=timezone.utc),
        status=Status.SUCESSO,
        linhas_arquivo=3,
        avisos="COLUNA_DESCONHECIDA: x",
    )
    cliente = ClienteFalso()
    bl.gravar_log(cliente, CONFIG, resultado)
    [(linhas, destino, job_config, _)] = cliente.jsons
    assert destino == "p.br.log_execucoes"
    assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_APPEND
    assert job_config.source_format == bigquery.SourceFormat.NEWLINE_DELIMITED_JSON
    assert linhas == [{
        "execucao_id": "e1",
        "mes_referencia": "2022-01-01",
        "inicio": "2026-12-01 12:00:00+00:00",
        "fim": "2026-12-01 12:05:00+00:00",
        "status": "SUCESSO",
        "linhas_arquivo": 3,
        "linhas_bronze": None,
        "linhas_silver": None,
        "linhas_descartadas": None,
        "mensagem_erro": None,
        "avisos": "COLUNA_DESCONHECIDA: x",
    }]
    assert type(linhas[0]["status"]) is str
    json.dumps(linhas)  # serializável
