"""O pipeline inteiro com MOTOR_TRANSFORMACAO=dataform dá as mesmas tabelas que o caminho Python.

A API do Dataform é trocada por uma execução local: o projeto é compilado pela CLI com as
variáveis que o job manda, e o SQL compilado de cada ação roda no BigQuery local (DuckDB),
em ordem de dependência. As conferências (assertions) também rodam e não podem devolver linhas.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from ingestion import dataform as df
from ingestion import main as m
from ingestion.gold_sql import NOME_GOLD, TABELAS_CONSUMO
from ingestion.meses import formatar_mes
from ingestion.schema_catalog import carregar_csv, versoes_do_catalogo
from tests.dataform_local import compilar, ordem, precisa_cli, sql
from tests.gcp_local import montar_pipeline
from tests.test_pipeline_schemas import gravar_parquet

pytestmark = precisa_cli

RAIZ = Path(__file__).resolve().parents[1]
CATALOGO = {e.mes_referencia: e for e in carregar_csv(RAIZ / "docs/schema/catalogo_schemas.csv")}
AMBIENTE_DATAFORM = {
    "MOTOR_TRANSFORMACAO": "dataform",
    "DATAFORM_REPOSITORIO": "projects/p/locations/us-central1/repositories/nyc-taxi",
    "DATAFORM_SA": "nyc-taxi-dataform@p.iam.gserviceaccount.com",
}


class DataformLocal:
    """Faz o papel de ingestion.dataform.executar no BigQuery local."""

    def __init__(self, bq: Any, pasta: Path):
        self.bq, self.pasta = bq, pasta
        self.chamadas: list[dict[str, Any]] = []
        self.falhar: set[str] = set()  # ações que devem falhar

    def __call__(self, config, config_df, vars_compilacao, tags, **_):
        self.chamadas.append({"vars": dict(vars_compilacao), "tags": list(tags), "config_df": config_df})
        falhas: dict[str, str] = {}
        executadas: set[str] = set()
        for acao in ordem(compilar(vars_compilacao, self.pasta), tags):
            nome = acao["target"]["name"]
            dependencias = {d["name"] for d in acao.get("dependencyTargets", [])}
            if nome in self.falhar or dependencias & set(falhas):
                falhas[nome] = "falha simulada" if nome in self.falhar else "dependência falhou"
                continue
            self._rodar(acao)
            executadas.add(nome)
        if falhas:
            raise df.FalhaDataform(f"invocação falhou: {falhas}", falhas)

    def _rodar(self, acao: dict[str, Any]) -> None:
        nome, texto, motor = acao["target"]["name"], sql(acao), self.bq.motor
        if nome == "yellow_trips":
            return  # o BigQuery local já cria a tabela da silver com o schema do DDL
        if acao.get("type") == "table":
            motor.criar(nome, f"CREATE OR REPLACE TABLE `p.g.{nome}`\nAS\n{texto}")
        elif nome == NOME_GOLD and "CREATE OR REPLACE TABLE" in texto:
            motor.criar(nome, texto)
        elif "BEGIN TRANSACTION" in texto:
            motor.trocar(texto)  # silver do mês ou gold incremental (os ASSERT de metadados ficam de fora)
        elif "query" in acao:  # conferência: não pode devolver linhas
            assert motor.rodar(texto) == [], nome
            # o Dataform grava cada conferência como view: nomes de coluna repetidos são recusados
            colunas = [d[0] for d in motor.con.description]
            assert len(colunas) == len(set(colunas)), (nome, colunas)
        else:
            raise AssertionError(f"ação inesperada {nome}: {texto[:200]}")


def _rodar(monkeypatch, pasta: Path, meses: list[date], motor: str, opcoes=(), falhar=()) -> dict[str, Any]:
    origem = pasta / "tlc"
    origem.mkdir(parents=True)
    (origem / "taxi_zone_lookup.csv").write_text(
        'LocationID,Borough,Zone,service_zone\n1,EWR,Newark Airport,EWR\n2,Queens,"Jamaica Bay",Boro Zone\n', encoding="utf-8")
    bq = montar_pipeline(monkeypatch, pasta, origem, versoes_do_catalogo(CATALOGO.values()))
    local = DataformLocal(bq, pasta)
    local.falhar = set(falhar)
    if motor == "dataform":
        for variavel, valor in AMBIENTE_DATAFORM.items():
            monkeypatch.setenv(variavel, valor)
        monkeypatch.setattr(m.df, "executar", local)
    else:
        monkeypatch.delenv("MOTOR_TRANSFORMACAO", raising=False)
    for mes in meses:
        gravar_parquet(CATALOGO[mes], origem / CATALOGO[mes].arquivo)
    codigo = m.main(["--start", formatar_mes(meses[0]), "--end", formatar_mes(meses[-1]), *opcoes])
    con = bq.motor.con
    tabelas = {
        "silver": con.execute("SELECT * EXCLUDE (carregado_em) FROM p.s.yellow_trips ORDER BY ALL").fetchall(),
        NOME_GOLD: con.execute(f"SELECT * FROM p.g.{NOME_GOLD} ORDER BY ALL").fetchall(),
    }
    for tabela in TABELAS_CONSUMO:
        existe = con.execute(f"SELECT COUNT(*) FROM duckdb_tables() WHERE schema_name = 'g' AND table_name = '{tabela}'").fetchone()[0]
        tabelas[tabela] = con.execute(f"SELECT * FROM p.g.{tabela} ORDER BY ALL").fetchall() if existe else None
    logs = [{k: v for k, v in log.items() if k not in ("execucao_id", "inicio", "fim")} for log in bq.logs]
    return {"codigo": codigo, "tabelas": tabelas, "logs": logs, "dataform": local}


MESES = [date(2018, 9, 1), date(2018, 10, 1), date(2018, 11, 1)]  # v6, v5, v5


@pytest.mark.parametrize("opcoes", [(), ("--gold-completo",)])
def test_dataform_da_as_mesmas_tabelas_e_logs_que_o_python(monkeypatch, tmp_path, opcoes):
    # O BigQuery local não roda o CREATE OR REPLACE do gold completo pelo caminho Python; partindo
    # do gold vazio, o completo e o incremental dão a mesma tabela.
    python = _rodar(monkeypatch, tmp_path / "python", MESES, "python")
    dataform = _rodar(monkeypatch, tmp_path / "dataform", MESES, "dataform", opcoes)
    assert python["codigo"] == dataform["codigo"] == 0
    assert python["tabelas"]["silver"] and python["tabelas"][NOME_GOLD]
    assert dataform["tabelas"] == python["tabelas"]
    assert dataform["logs"] == python["logs"]
    [chamada] = dataform["dataform"].chamadas
    assert chamada["tags"] == ["silver", "gold", "consumo"]
    assert chamada["vars"]["gold_completo"] == ("true" if opcoes else "false")
    assert chamada["config_df"].git_ref == "main"


def test_skip_gold_roda_so_a_silver(monkeypatch, tmp_path):
    resultado = _rodar(monkeypatch, tmp_path, MESES[:1], "dataform", ["--skip-gold"])
    assert resultado["codigo"] == 0
    assert resultado["dataform"].chamadas[0]["tags"] == ["silver"]
    assert resultado["tabelas"]["silver"] and not resultado["tabelas"][NOME_GOLD]


def test_skip_transform_nao_chama_o_dataform(monkeypatch, tmp_path):
    resultado = _rodar(monkeypatch, tmp_path, MESES[:1], "dataform", ["--skip-transform"])
    assert resultado["codigo"] == 0 and resultado["dataform"].chamadas == []
    assert resultado["logs"][0]["status"] == "SUCESSO" and resultado["logs"][0]["linhas_silver"] is None


def test_falha_na_silver_de_um_mes_marca_so_esse_mes(monkeypatch, tmp_path):
    resultado = _rodar(monkeypatch, tmp_path, MESES[:2], "dataform", falhar={"silver_2018_10"})
    assert resultado["codigo"] == 1
    status = {log["mes_referencia"]: (log["status"], log["mensagem_erro"]) for log in resultado["logs"]}
    assert status["2018-09-01"] == ("SUCESSO", None)
    assert status["2018-10-01"][0] == "FALHA" and "silver_2018_10" in status["2018-10-01"][1]
    assert not resultado["tabelas"][NOME_GOLD]  # o gold depende de todos os meses da silver


def test_falha_no_gold_deixa_os_meses_com_sucesso(monkeypatch, tmp_path):
    resultado = _rodar(monkeypatch, tmp_path, MESES[:1], "dataform", falhar={NOME_GOLD})
    assert resultado["codigo"] == 1
    assert [log["status"] for log in resultado["logs"]] == ["SUCESSO"]
    assert resultado["logs"][0]["linhas_silver"] == resultado["logs"][0]["linhas_bronze"]


def test_dataform_sem_repositorio_configurado_recusa(monkeypatch, tmp_path):
    monkeypatch.setenv("MOTOR_TRANSFORMACAO", "dataform")
    monkeypatch.delenv("DATAFORM_REPOSITORIO", raising=False)
    for variavel, valor in {"GCP_PROJECT_ID": "p", "GCS_BUCKET": "b", "BQ_DATASET_BRONZE": "b",
                            "BQ_DATASET_SILVER": "s", "BQ_DATASET_GOLD": "g", "BQ_LOCATION": "us"}.items():
        monkeypatch.setenv(variavel, valor)
    assert m.main(["--start", "2019-01", "--end", "2019-01", "--dry-run"]) == 1
