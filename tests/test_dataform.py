"""O projeto do Dataform (definitions/, includes/) gera o mesmo SQL que o caminho Python.

Compila o projeto com a CLI do Dataform (tests/dataform_local.py) e compara o SQL compilado com o de
ingestion/silver_sql.py, ingestion/gold_sql.py e transformations/. Sem a CLI no PATH, os
testes de compilação são pulados.
"""

from __future__ import annotations

import json
import re
from datetime import date
from typing import Any

import pytest

from ingestion import dataform as df
from ingestion.config import Config
from ingestion.gold_sql import COLUNAS_GOLD, TABELAS_CONSUMO, gerar_sql_incremental, sql_completo, sql_consumo
from ingestion.parametros_gold import PARAMETROS_GOLD, valores_sql
from ingestion.schema_catalog import ARQUIVO_CSV, PASTA_CATALOGO, Coluna, EntradaCatalogo, carregar_csv
from ingestion.silver_sql import COLUNAS_SILVER, gerar_sql_silver
from ingestion.sql import renderizar
from tests.dataform_local import RAIZ, precisa_cli
from tests.dataform_local import acoes as _acoes
from tests.dataform_local import compilar as compilar_projeto
from tests.dataform_local import sql as _sql

VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}
CONFIG = Config(projeto="p", bucket="bk", dataset_bronze="b", dataset_silver="s", dataset_gold="g", localizacao="us-central1")
CATALOGO = carregar_csv(RAIZ / PASTA_CATALOGO / ARQUIVO_CSV)


@pytest.fixture(scope="module")
def compilar(tmp_path_factory):
    pasta = tmp_path_factory.mktemp("dataform")

    def _f(**kwargs: Any) -> dict[str, Any]:
        return compilar_projeto(df.variaveis(CONFIG, **kwargs), pasta)

    return _f


def _normalizar(sql: str) -> str:
    """Sem comentários de linha e com os espaços colapsados."""
    sem_comentarios = "\n".join(linha for linha in sql.splitlines() if not linha.strip().startswith("--"))
    return " ".join(sem_comentarios.split()).removesuffix(";").strip()


def _a_partir_de(sql: str, marcador: str) -> str:
    return sql[sql.index(marcador):]


# ---------------------------------------------------------------- parâmetros (sem CLI)


def _js_objeto(nome: str, texto: str) -> str:
    return re.search(rf"const {nome} = (\{{.*?\n\}});", texto, re.S).group(1)


def test_regra_do_gold_js_igual_a_do_python():
    texto = (RAIZ / "includes/gold.js").read_text(encoding="utf-8")
    regra = dict(re.findall(r"^\s+(\w+): (\d+(?:\.\d+)?),", _js_objeto("REGRA", texto), re.M))
    assert {f"regra_{k}": float(v) for k, v in regra.items()} == {k: float(v) for k, v in PARAMETROS_GOLD.items()}
    assert re.search(r'const PARAMETROS = "(\w+)";', texto).group(1) == valores_sql()["gold_parametros"]
    colunas = re.search(r"const COLUNAS = \[(.*?)\];", texto, re.S).group(1)
    assert tuple(re.findall(r'"(\w+)"', colunas)) == COLUNAS_GOLD


def test_colunas_da_silver_js_iguais_as_do_python():
    # A ordem do INSERT vem de COLUNAS_ORIGEM e ZONAS_SILVER: confere pelos nomes de origem.
    texto = (RAIZ / "includes/silver.js").read_text(encoding="utf-8")
    origem = re.findall(r'^\s+\["(\w+)", "(\w+)", "(\w+)", (true|false)\],', texto, re.M)
    from ingestion.silver_sql import COLUNAS_ORIGEM

    assert [(n, t, o, v == "true") for n, t, o, v in origem] == [
        (c.nome, c.tipo, c.origem, c.valor_usd) for c in COLUNAS_ORIGEM
    ]
    assert not any(c.sinonimos for c in COLUNAS_ORIGEM), "sinônimo novo: levar também para includes/silver.js"


# ---------------------------------------------------------------- variáveis (sem CLI)


def test_variaveis_com_catalogo_e_meses():
    [jan] = [e for e in CATALOGO if e.mes_referencia == date(2019, 1, 1)]
    vars_compilacao = df.variaveis(CONFIG, [jan])
    assert vars_compilacao["bronze"] == "b" and vars_compilacao["gold"] == "g"
    assert vars_compilacao["meses"] == "" and vars_compilacao["gold_completo"] == "false"
    [item] = json.loads(vars_compilacao["catalogo"])
    assert item["mes"] == "2019-01-01" and item["versao"] == jan.schema_version
    assert item["colunas"][0] == ["VendorID", jan.colunas[0].tipo]


def test_variaveis_recusam_mes_fora_do_escopo():
    with pytest.raises(ValueError):
        df.variaveis(CONFIG, meses_gold=[date(2010, 12, 1)])


def test_tags_e_nomes_das_acoes():
    assert df.tags() == ["silver", "gold", "consumo"]
    assert df.tags(com_gold=False) == ["silver"]
    assert df.tags(com_silver=False) == ["gold", "consumo"]
    assert df.nome_acao_silver(date(2019, 1, 1)) == "silver_2019_01"
    assert df.mes_da_acao("silver_2019_01") == date(2019, 1, 1)
    assert df.mes_da_acao("silver_igual_bronze") is None
    assert df.mes_da_acao("agg_corridas_dia") is None


# ---------------------------------------------------------------- compilação


@precisa_cli
def test_silver_de_todos_os_meses_do_catalogo_igual_ao_python(compilar):
    acoes = _acoes(compilar(entradas=CATALOGO))
    assert len(CATALOGO) > 180
    for entrada in CATALOGO:
        python = renderizar(gerar_sql_silver(entrada).sql, VALORES)
        dataform = _sql(acoes[df.nome_acao_silver(entrada.mes_referencia)])
        # a 1ª linha é o comentário "Gerado por ..."
        assert dataform.strip().split("\n", 1)[1] == python.split("\n", 1)[1].rstrip("\n"), entrada.mes_referencia


def _entrada(mes: date, colunas: list[tuple[str, str]]) -> EntradaCatalogo:
    base = next(e for e in CATALOGO if e.mes_referencia == date(2024, 1, 1))
    return EntradaCatalogo(
        mes_referencia=mes, arquivo=base.arquivo, linhas_arquivo=1,
        colunas=tuple(Coluna(n, t) for n, t in colunas), schema_hash="x", schema_version="v99",
        catalogado_em=base.catalogado_em,
    )


@precisa_cli
def test_silver_com_drift_sintetico_igual_ao_python(compilar):
    base = next(e for e in CATALOGO if e.mes_referencia == date(2024, 1, 1))
    colunas = [(c.nome, c.tipo) for c in base.colunas]
    casos = [
        _entrada(date(2030, 1, 1), colunas + [("request_source", "string"), ("Coluna Estranha`", "int64")]),
        _entrada(date(2030, 2, 1), [(n, "date32[day]" if n == "trip_distance" else t) for n, t in colunas]),
        _entrada(date(2030, 3, 1), [(n, "null" if n == "payment_type" else t) for n, t in colunas]),
        _entrada(date(2030, 4, 1), [(n, "dictionary<values=string, indices=int32, ordered=0>" if n == "store_and_fwd_flag" else t) for n, t in colunas]),
        _entrada(date(2030, 5, 1), [(n, "decimal128(10, 2)" if n == "fare_amount" else t) for n, t in colunas[:-3]]),
    ]
    acoes = _acoes(compilar(entradas=casos))
    for entrada in casos:
        python = renderizar(gerar_sql_silver(entrada).sql, VALORES)
        dataform = _sql(acoes[df.nome_acao_silver(entrada.mes_referencia)])
        assert dataform.strip().split("\n", 1)[1] == python.split("\n", 1)[1].rstrip("\n"), entrada.mes_referencia


@precisa_cli
def test_mes_com_colunas_conflitantes_vira_acao_que_falha(compilar):
    base = next(e for e in CATALOGO if e.mes_referencia == date(2024, 1, 1))
    conflito = _entrada(date(2030, 6, 1), [(c.nome, c.tipo) for c in base.colunas] + [("vendor_id", "int64")])
    with pytest.raises(ValueError):
        gerar_sql_silver(conflito)
    sql = _sql(_acoes(compilar(entradas=[conflito]))["silver_2030_06"])
    assert sql.startswith("SELECT ERROR(") and "vendor_id" in sql


@precisa_cli
def test_ddl_da_silver_igual_ao_arquivo(compilar):
    dataform = _sql(_acoes(compilar())["yellow_trips"])
    arquivo = renderizar((RAIZ / "transformations/ddl/silver/yellow_trips.sql").read_text(encoding="utf-8"), VALORES)
    assert _normalizar(dataform) == _normalizar(arquivo)
    assert all(f" {c} " in dataform for c in COLUNAS_SILVER)


@precisa_cli
def test_gold_completo_igual_ao_python(compilar):
    acao = _acoes(compilar(gold_completo=True))["agg_corridas_dia"]
    assert not acao.get("disabled")
    assert _normalizar(_sql(acao)) == _normalizar(renderizar(sql_completo(), VALORES))


@precisa_cli
def test_gold_incremental_igual_ao_python_e_confere_a_regra(compilar):
    meses = [date(2019, 1, 1), date(2022, 3, 1)]
    sql = _sql(_acoes(compilar(meses_gold=meses))["agg_corridas_dia"])
    python = renderizar(gerar_sql_incremental(meses), VALORES)
    assert _normalizar(_a_partir_de(sql, "BEGIN\n")) == _normalizar(_a_partir_de(python, "BEGIN\n"))
    assert "INFORMATION_SCHEMA.COLUMNS" in sql and f"'{','.join(COLUNAS_GOLD)}'" in sql
    assert f"LIKE '%{valores_sql()['gold_parametros']}%'" in sql


@precisa_cli
def test_gold_usa_os_meses_do_catalogo_e_depende_da_silver(compilar):
    entradas = [e for e in CATALOGO if e.mes_referencia in (date(2019, 1, 1), date(2019, 2, 1))]
    acoes = _acoes(compilar(entradas=entradas))
    gold = acoes["agg_corridas_dia"]
    assert "mes_referencia IN (DATE '2019-01-01', DATE '2019-02-01')" in _sql(gold)
    dependencias = {t["name"] for t in gold["dependencyTargets"]}
    assert {"yellow_trips", "silver_2019_01", "silver_2019_02"} <= dependencias
    assert {"b", "s"} >= {t["schema"] for t in acoes["silver_2019_01"]["dependencyTargets"]}


@precisa_cli
def test_sem_meses_o_gold_fica_desligado(compilar):
    acoes = _acoes(compilar())
    assert acoes["agg_corridas_dia"].get("disabled") is True
    assert not any(nome.startswith("silver_") for nome in acoes)


@precisa_cli
@pytest.mark.parametrize("tabela", TABELAS_CONSUMO)
def test_consumo_igual_ao_python(compilar, tabela):
    acao = _acoes(compilar(gold_completo=True))[tabela]
    assert acao["type"] == "table" and acao["target"]["schema"] == "g"
    arquivo = renderizar(sql_consumo(tabela), VALORES)
    select = arquivo.split("\nAS\n", 1)[1]
    assert _normalizar(_sql(acao)) == _normalizar(select)
    # colunas e descrições iguais às do DDL
    ddl = re.findall(r"^\s+(\w+)\s+\w+\s+OPTIONS \(description = '(.*)'\),?$", arquivo, re.M)
    assert [(c["path"][0], c["description"]) for c in acao["actionDescriptor"]["columns"]] == ddl
    assert f"description = '{acao['actionDescriptor']['description']}'" in arquivo


@precisa_cli
def test_conferencias_dependem_das_acoes_certas(compilar):
    entradas = [e for e in CATALOGO if e.mes_referencia == date(2019, 1, 1)]
    acoes = _acoes(compilar(entradas=entradas))
    for nome, tag in [
        ("silver_igual_bronze", "silver"), ("silver_flag_qualidade", "silver"),
        ("gold_igual_silver", "gold"), ("gold_grao_unico", "gold"), ("consumo_igual_gold", "consumo"),
    ]:
        assert acoes[nome]["tags"] == [tag], nome
    assert "`p.b.yellow_trips_201901`" in _sql(acoes["silver_igual_bronze"])
    assert {t["name"] for t in acoes["silver_igual_bronze"]["dependencyTargets"]} >= {"silver_2019_01"}


@precisa_cli
def test_cada_acao_tem_uma_tag_da_invocacao(compilar):
    entradas = [e for e in CATALOGO if e.mes_referencia == date(2019, 1, 1)]
    acoes = _acoes(compilar(entradas=entradas))
    for nome, acao in acoes.items():
        assert len(acao.get("tags", [])) == 1 and acao["tags"][0] in df.tags(), nome


# ---------------------------------------------------------------- API (cliente falso)


class _Estado:
    def __init__(self, nome: str):
        self.name = nome


class _ClienteFalso:
    def __init__(self, estados: list[str], erros: list[str] = (), falhas: dict[str, str] | None = None,
                 acoes: list[Any] = ()):
        from types import SimpleNamespace

        self._ns = SimpleNamespace
        self.estados, self.erros, self.falhas = list(estados), list(erros), falhas or {}
        self.acoes = list(acoes)
        self.pedidos: dict[str, Any] = {}
        self.consultas = 0

    def create_compilation_result(self, parent, compilation_result):
        self.pedidos["compilacao"] = (parent, compilation_result)
        erros = [self._ns(path="definitions/x.sqlx", message=m) for m in self.erros]
        return self._ns(name=f"{parent}/compilationResults/1", compilation_errors=erros)

    def _invocacao(self):
        return self._ns(name="inv/1", state=_Estado(self.estados.pop(0)))

    def create_workflow_invocation(self, parent, workflow_invocation):
        self.pedidos["invocacao"] = workflow_invocation
        return self._invocacao()

    def get_workflow_invocation(self, name):
        self.consultas += 1
        return self._invocacao()

    def query_compilation_result_actions(self, request):
        assert request.name.endswith("/compilationResults/1")
        return self.acoes

    def query_workflow_invocation_actions(self, request):
        return [
            self._ns(target=self._ns(name=nome), state=_Estado("FAILED"), failure_reason=motivo)
            for nome, motivo in self.falhas.items()
        ] + [self._ns(target=self._ns(name="ok"), state=_Estado("SUCCEEDED"), failure_reason="")]


CONFIG_DF = df.ConfigDataform(repositorio="projects/p/locations/us-central1/repositories/r", conta_servico="sa@p")


def _acao(nome: str, tipo: str, sql: str, tag: str, desligada: bool = False):
    from google.cloud import dataform_v1 as d

    A = d.CompilationResultAction
    alvo = d.Target(database="p", schema="s", name=nome)
    if tipo == "operations":
        return A(target=alvo, operations=A.Operations(queries=[sql], tags=[tag], disabled=desligada))
    if tipo == "assertion":
        return A(target=alvo, assertion=A.Assertion(select_query=sql, tags=[tag], disabled=desligada))
    if tipo == "declaration":
        return A(target=alvo, declaration=A.Declaration())
    return A(target=alvo, relation=A.Relation(select_query=sql, tags=[tag], disabled=desligada))


class _BigQueryFalso:
    """Dry run: devolve os bytes do texto `bytes=N` no SQL; `nao_existe` levanta NotFound."""

    def __init__(self):
        self.consultas: list[tuple[str, Any]] = []

    def query(self, sql, job_config, location):
        from types import SimpleNamespace

        from google.api_core.exceptions import NotFound

        assert job_config.dry_run and location == "us-central1"
        self.consultas.append((sql, job_config))
        if "nao_existe" in sql:
            raise NotFound("Not found: Table p:s.yellow_trips")
        comandos = [linha for linha in sql.splitlines() if linha.strip() and not linha.strip().startswith("--")]
        if comandos and comandos[0].startswith("ASSERT"):
            # como o BigQuery com o gold incremental: script que abre com ASSERT estima 0
            return SimpleNamespace(total_bytes_processed=0)
        return SimpleNamespace(total_bytes_processed=int(re.search(r"bytes=(\d+)", sql).group(1)))


GIB = 1024**3


def test_executar_compila_a_main_com_as_variaveis_e_espera():
    cliente = _ClienteFalso(["RUNNING", "RUNNING", "SUCCEEDED"])
    esperas: list[float] = []
    vars_compilacao = df.variaveis(CONFIG, meses_gold=[date(2019, 1, 1)])
    df.executar(CONFIG, CONFIG_DF, vars_compilacao, ["gold", "consumo"], cliente=cliente, cliente_bq=_BigQueryFalso(), esperar=esperas.append)
    parent, compilacao = cliente.pedidos["compilacao"]
    assert parent == CONFIG_DF.repositorio and compilacao.git_commitish == "main"
    assert compilacao.code_compilation_config.default_database == "p"
    assert dict(compilacao.code_compilation_config.vars) == vars_compilacao
    config_inv = cliente.pedidos["invocacao"].invocation_config
    assert list(config_inv.included_tags) == ["gold", "consumo"] and config_inv.service_account == "sa@p"
    assert cliente.consultas == 2 and esperas == [df.ESPERA_S] * 2


def test_executar_recusa_erro_de_compilacao():
    cliente = _ClienteFalso([], erros=["variável catalogo: mês inválido"])
    with pytest.raises(df.FalhaDataform, match="mês inválido") as erro:
        df.executar(CONFIG, CONFIG_DF, {}, ["silver"], cliente=cliente, cliente_bq=_BigQueryFalso(), esperar=lambda _: None)
    assert erro.value.acoes == {} and "invocacao" not in cliente.pedidos


def test_executar_lista_as_acoes_que_falharam():
    cliente = _ClienteFalso(["RUNNING", "FAILED"], falhas={"silver_2019_01": "Query error: x"})
    with pytest.raises(df.FalhaDataform, match="silver_2019_01: Query error") as erro:
        df.executar(CONFIG, CONFIG_DF, {}, ["silver"], cliente=cliente, cliente_bq=_BigQueryFalso(), esperar=lambda _: None)
    assert erro.value.acoes == {"silver_2019_01": "Query error: x"}


def test_executar_desiste_depois_do_limite():
    cliente = _ClienteFalso(["RUNNING"] * 10)
    with pytest.raises(df.FalhaDataform, match="não terminou"):
        df.executar(CONFIG, CONFIG_DF, {}, ["silver"], cliente=cliente, cliente_bq=_BigQueryFalso(), esperar=lambda _: None, espera_s=10, limite_s=30)


def test_motor_e_config_do_ambiente():
    assert df.motor({}) == "python" and df.motor({"MOTOR_TRANSFORMACAO": "Dataform"}) == "dataform"
    with pytest.raises(df.ConfiguracaoInvalida):
        df.motor({"MOTOR_TRANSFORMACAO": "airflow"})
    with pytest.raises(df.ConfiguracaoInvalida, match="DATAFORM_SA"):
        df.ConfigDataform.do_ambiente({"DATAFORM_REPOSITORIO": "r"})
    config = df.ConfigDataform.do_ambiente({"DATAFORM_REPOSITORIO": "r", "DATAFORM_SA": "s", "DATAFORM_GIT_REF": "dev"})
    assert config == df.ConfigDataform("r", "s", "dev")
    assert config.tetos == {"silver": 5 * GIB, "gold": 10 * GIB, "consumo": 1 * GIB}


def test_tetos_pelas_variaveis_de_ambiente():
    assert df.tetos({"DATAFORM_TETO_GIB_SILVER": "0,5", "DATAFORM_TETO_GIB_GOLD": "20"}) == {
        "silver": GIB // 2, "gold": 20 * GIB, "consumo": GIB}
    for invalido in ("0", "-1", "dez", "nan"):
        with pytest.raises(df.ConfiguracaoInvalida, match="DATAFORM_TETO_GIB_CONSUMO"):
            df.tetos({"DATAFORM_TETO_GIB_CONSUMO": invalido})


def _acoes_tipicas():
    return [
        _acao("taxi_zone_lookup", "declaration", "", ""),
        _acao("silver_2019_01", "operations", "BEGIN -- bytes=%d" % (2 * GIB), "silver"),
        _acao("silver_igual_bronze", "assertion", "SELECT 1 -- bytes=1000", "silver"),
        _acao("agg_corridas_dia", "operations", "BEGIN -- bytes=%d" % (3 * GIB), "gold"),
        _acao("agg_q2_um_dia", "table", "SELECT 2 -- bytes=5000", "consumo"),
        _acao("desligada", "operations", "SELECT -- bytes=%d" % (99 * GIB), "gold", desligada=True),
    ]


def test_trava_estima_cada_acao_ligada_das_tags_e_deixa_rodar():
    cliente, bq = _ClienteFalso(["SUCCEEDED"], acoes=_acoes_tipicas()), _BigQueryFalso()
    estimativas = df.executar(CONFIG, CONFIG_DF, {}, ["silver", "gold"], cliente=cliente, cliente_bq=bq, esperar=lambda _: None)
    assert [(e.acao, e.tag, e.bytes) for e in estimativas] == [
        ("silver_2019_01", "silver", 2 * GIB), ("silver_igual_bronze", "silver", 1000), ("agg_corridas_dia", "gold", 3 * GIB)]
    assert all(not job.use_query_cache for _, job in bq.consultas)
    assert "invocacao" in cliente.pedidos


def test_trava_recusa_antes_de_criar_a_invocacao():
    cliente = _ClienteFalso(["SUCCEEDED"], acoes=_acoes_tipicas())
    tetos = {**df.TETOS_PADRAO, "silver": GIB}
    with pytest.raises(df.FalhaDataform, match="trava de bytes.*silver_2019_01.*DATAFORM_TETO_GIB_SILVER") as erro:
        df.executar(CONFIG, CONFIG_DF, {}, df.tags(), cliente=cliente, cliente_bq=_BigQueryFalso(), tetos_por_tag=tetos)
    assert "invocacao" not in cliente.pedidos and erro.value.acoes == {}


def test_trava_usa_os_tetos_da_configuracao():
    cliente = _ClienteFalso(["SUCCEEDED"], acoes=_acoes_tipicas())
    config_df = df.ConfigDataform("r", "s", tetos={**df.TETOS_PADRAO, "consumo": 1000})
    with pytest.raises(df.FalhaDataform, match="agg_q2_um_dia"):
        df.executar(CONFIG, config_df, {}, df.tags(), cliente=cliente, cliente_bq=_BigQueryFalso())


def test_tabela_criada_na_mesma_execucao_fica_sem_estimativa_e_nao_bloqueia(caplog):
    acoes = [_acao("silver_2019_01", "operations", "INSERT INTO nao_existe", "silver")]
    cliente = _ClienteFalso(["SUCCEEDED"], acoes=acoes)
    [estimativa] = df.executar(CONFIG, CONFIG_DF, {}, ["silver"], cliente=cliente, cliente_bq=_BigQueryFalso(),
                               esperar=lambda _: None)
    assert estimativa.bytes is None and "Not found" in estimativa.motivo and not estimativa.passou
    assert "invocacao" in cliente.pedidos and "sem estimativa" in caplog.text


GOLD_COM_ASSERT = """-- confere o gold
ASSERT (SELECT 1) = 1 AS 'schema';

ASSERT (SELECT 1) = 1 AS 'regra';

BEGIN
  BEGIN TRANSACTION;
  DELETE FROM g WHERE true;
  INSERT INTO g SELECT * FROM s -- bytes=%d
  ;
  COMMIT TRANSACTION;
END;"""


def test_partes_para_estimar_separa_os_assert_do_bloco():
    antes, bloco = df.partes_para_estimar(GOLD_COM_ASSERT % 5)
    assert antes.startswith("-- confere") and antes.rstrip().endswith("'regra';")
    assert bloco.startswith("BEGIN\n  BEGIN TRANSACTION;") and bloco.endswith("END;")
    # só comentários antes do BEGIN (silver) ou sem bloco (consumo, DDL): vai inteiro
    silver = "-- Gerado por includes/silver.js\n-- Colunas ausentes: nenhuma\nBEGIN\n  SELECT 1;\nEND;"
    assert df.partes_para_estimar(silver) == [silver.split("\n", 2)[2]]
    assert df.partes_para_estimar("SELECT 1") == ["SELECT 1"]
    assert df.partes_para_estimar("CREATE TABLE t (x INT64);\nALTER TABLE t ADD COLUMN y INT64;") == [
        "CREATE TABLE t (x INT64);\nALTER TABLE t ADD COLUMN y INT64;"]


def test_trava_soma_o_bloco_do_gold_que_comeca_com_assert():
    acoes = [_acao("agg_corridas_dia", "operations", GOLD_COM_ASSERT % (3 * GIB), "gold")]
    bq = _BigQueryFalso()
    [estimativa] = df.executar(CONFIG, CONFIG_DF, {}, ["gold"], cliente=_ClienteFalso(["SUCCEEDED"], acoes=acoes),
                               cliente_bq=bq, so_estimar=True)
    assert estimativa.bytes == 3 * GIB and len(bq.consultas) == 2
    with pytest.raises(df.FalhaDataform, match="trava de bytes.*agg_corridas_dia"):
        df.executar(CONFIG, CONFIG_DF, {}, ["gold"], cliente=_ClienteFalso(["SUCCEEDED"], acoes=acoes),
                    cliente_bq=_BigQueryFalso(), tetos_por_tag={"gold": 2 * GIB})


@precisa_cli
def test_partes_para_estimar_nos_scripts_compilados(compilar):
    entradas = [e for e in CATALOGO if e.mes_referencia == date(2019, 1, 1)]
    acoes = _acoes(compilar(meses_gold=[date(2019, 1, 1)], entradas=entradas))
    antes, bloco = df.partes_para_estimar(_sql(acoes["agg_corridas_dia"]))
    assert antes.count("ASSERT (") == 2 and "INSERT INTO" in bloco and "ASSERT" not in bloco
    assert len(df.partes_para_estimar(_sql(acoes["silver_2019_01"]))) == 1


def test_so_estimar_nao_cria_invocacao():
    cliente = _ClienteFalso([], acoes=_acoes_tipicas())
    estimativas = df.executar(CONFIG, CONFIG_DF, {}, df.tags(), cliente=cliente, cliente_bq=_BigQueryFalso(),
                              tetos_por_tag={**df.TETOS_PADRAO, "gold": GIB}, so_estimar=True)
    assert "invocacao" not in cliente.pedidos
    assert [e.acao for e in estimativas if e.passou] == ["agg_corridas_dia"]


def test_cli_imprime_as_variaveis(monkeypatch, capsys):
    for var, valor in {"GCP_PROJECT_ID": "p", "GCS_BUCKET": "bk", "BQ_DATASET_BRONZE": "b",
                       "BQ_DATASET_SILVER": "s", "BQ_DATASET_GOLD": "g", "BQ_LOCATION": "us-central1"}.items():
        monkeypatch.setenv(var, valor)
    assert df.main(["--mes", "2019-01", "--imprimir"]) == 0
    impresso = json.loads(capsys.readouterr().out)
    assert impresso["silver"] == "s" and json.loads(impresso["catalogo"])[0]["mes"] == "2019-01-01"
    assert df.main(["--so-gold", "--mes", "2019-01", "--imprimir"]) == 0
    impresso = json.loads(capsys.readouterr().out)
    assert impresso["catalogo"] == "[]" and impresso["meses"] == "2019-01-01"


def test_cli_estimar_mostra_os_bytes_e_falha_se_passar(monkeypatch, capsys):
    for var, valor in {"GCP_PROJECT_ID": "p", "GCS_BUCKET": "bk", "BQ_DATASET_BRONZE": "b", "BQ_DATASET_SILVER": "s",
                       "BQ_DATASET_GOLD": "g", "BQ_LOCATION": "us-central1", "DATAFORM_REPOSITORIO": "r",
                       "DATAFORM_SA": "sa"}.items():
        monkeypatch.setenv(var, valor)
    chamadas = []

    def falso(config, config_df, vars_compilacao, tags_invocacao, **kwargs):
        chamadas.append(kwargs)
        return [df.Estimativa("silver_2019_01", "silver", 5 * GIB, GIB // 2),
                df.Estimativa("agg_corridas_dia", "gold", GIB, 2 * GIB),
                df.Estimativa("agg_q2_um_dia", "consumo", GIB, None, "Not found")]

    monkeypatch.setattr(df, "executar", falso)
    assert df.main(["--mes", "2019-01", "--estimar"]) == 1
    saida = capsys.readouterr().out
    assert chamadas == [{"so_estimar": True}]
    assert "0.500 GiB" in saida and "ACIMA DO TETO" in saida and "sem estimativa (Not found)" in saida
