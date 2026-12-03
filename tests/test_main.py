"""Testes do fluxo da ingestão com download e GCS falsos (sem rede nem GCP)."""

from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import main as m
from ingestion.log import Status
from ingestion.meses import MesIndisponivel, OrigemBloqueada

AMBIENTE = {
    "GCP_PROJECT_ID": "p",
    "GCS_BUCKET": "b",
    "BQ_DATASET_BRONZE": "br",
    "BQ_DATASET_SILVER": "si",
    "BQ_DATASET_GOLD": "go",
    "BQ_LOCATION": "us-central1",
}


@pytest.fixture
def ambiente(monkeypatch):
    for var, valor in AMBIENTE.items():
        monkeypatch.setenv(var, valor)


@pytest.fixture
def falsos(monkeypatch):
    """Download e GCS falsos. `comportamento` define o que acontece por arquivo."""
    estado = {"baixados": [], "enviados": [], "comportamento": {}}

    def baixar(url, destino):
        estado["baixados"].append(url.rsplit("/", 1)[1])
        acao = estado["comportamento"].get(destino.name, "ok")
        if acao == "indisponivel":
            raise MesIndisponivel(url)
        if acao == "bloqueado":
            raise OrigemBloqueada(url)
        if acao == "erro":
            raise RuntimeError("rede caiu")
        if acao == "corrompido":
            destino.write_bytes(b"isto nao e parquet")
        elif acao == "coluna_nova":
            pq.write_table(pa.table({"VendorID": [1, 2, 3], "request_source": ["a", "b", "c"]}), destino)
        elif destino.suffix == ".csv":
            destino.write_text("LocationID,Borough\n1,EWR\n")
        else:
            pq.write_table(pa.table({"VendorID": [1, 2, 3]}), destino)
        return destino.stat().st_size

    def enviar(arquivo, bucket, caminho, cliente):
        assert Path(arquivo).exists()
        estado["enviados"].append(caminho)
        return f"gs://{bucket}/{caminho}"

    monkeypatch.setattr(m, "baixar", baixar)
    monkeypatch.setattr(m, "enviar", enviar)
    monkeypatch.setattr(m.storage, "Client", lambda project: object())
    return estado


def test_dry_run_nao_baixa_nem_envia(ambiente, falsos):
    assert m.main(["--start", "2024-01", "--end", "2024-02", "--dry-run"]) == 0
    assert falsos["baixados"] == [] and falsos["enviados"] == []


def test_fluxo_com_sucesso_indisponivel_e_falha(ambiente, falsos):
    falsos["comportamento"] = {
        "yellow_tripdata_2024-02.parquet": "indisponivel",
        "yellow_tripdata_2024-03.parquet": "erro",
    }
    assert m.main(["--start", "2024-01", "--end", "2024-04", "--skip-bigquery"]) == 1
    assert falsos["enviados"] == [
        "raw/taxi_zone_lookup/taxi_zone_lookup.csv",
        "raw/ano=2024/mes=01/yellow_tripdata_2024-01.parquet",
        "raw/ano=2024/mes=04/yellow_tripdata_2024-04.parquet",
    ]


def test_mes_indisponivel_nao_e_falha(ambiente, falsos):
    falsos["comportamento"] = {"yellow_tripdata_2030-01.parquet": "indisponivel"}
    assert m.main(["--start", "2030-01", "--end", "2030-01", "--skip-bigquery"]) == 0


def test_falha_nas_zonas_interrompe(ambiente, falsos):
    falsos["comportamento"] = {"taxi_zone_lookup.csv": "erro"}
    assert m.main(["--start", "2024-01", "--end", "2024-01", "--skip-bigquery"]) == 1
    assert falsos["baixados"] == ["taxi_zone_lookup.csv"]


def test_processar_mes_parquet_corrompido(ambiente, falsos, tmp_path):
    falsos["comportamento"] = {"yellow_tripdata_2024-01.parquet": "corrompido"}
    ctx = m.Contexto(m.Config.do_ambiente(), "exec-1", tmp_path, object())
    resultado = m.processar_mes(date(2024, 1, 1), ctx)
    assert resultado.status is Status.FALHA
    assert resultado.mensagem_erro and resultado.fim is not None
    assert falsos["enviados"] == []
    assert list(tmp_path.iterdir()) == []  # arquivo local apagado


def test_processar_mes_origem_bloqueada_e_falha(ambiente, falsos, tmp_path):
    # 403 com o arquivo de controle também recusado: bloqueio da CDN, não mês ausente
    falsos["comportamento"] = {"yellow_tripdata_2024-01.parquet": "bloqueado"}
    ctx = m.Contexto(m.Config.do_ambiente(), "exec-1", tmp_path, object())
    resultado = m.processar_mes(date(2024, 1, 1), ctx)
    assert resultado.status is Status.FALHA
    assert resultado.mensagem_erro.startswith("OrigemBloqueada")


def test_origem_bloqueada_sai_com_erro(ambiente, falsos):
    falsos["comportamento"] = {"yellow_tripdata_2024-02.parquet": "bloqueado"}
    assert m.main(["--start", "2024-01", "--end", "2024-02", "--skip-bigquery"]) == 1


def test_processar_mes_sucesso(ambiente, falsos, tmp_path):
    ctx = m.Contexto(m.Config.do_ambiente(), "exec-1", tmp_path, object())
    resultado = m.processar_mes(date(2024, 1, 1), ctx)
    assert (resultado.status, resultado.linhas_arquivo, resultado.execucao_id) == (Status.SUCESSO, 3, "exec-1")
    assert list(tmp_path.iterdir()) == []


def test_sem_meses_usa_m_menos_2():
    _, meses = m._parse_args(["--skip-bigquery"], hoje=date(2026, 1, 15))
    assert meses == [date(2025, 11, 1)]


@pytest.mark.parametrize(
    "argv",
    [
        ["--start", "2024-01", "--skip-bigquery"],  # só um dos dois
        ["--start", "2024-02", "--end", "2024-01", "--skip-bigquery"],  # invertido
    ],
)
def test_argumentos_invalidos(argv):
    with pytest.raises(SystemExit) as saida:
        m._parse_args(argv, hoje=date(2026, 11, 30))
    assert saida.value.code == 2


@pytest.mark.parametrize(
    "intervalo",
    [("2009-01", "2009-01"), ("2010-12", "2010-12"), ("2010-12", "2011-02")],  # o misto também é recusado
)
@pytest.mark.parametrize("modo", ["--skip-bigquery", "--dry-run"])
def test_mes_antes_de_2011_recusado_sem_baixar(ambiente, falsos, capsys, intervalo, modo):
    inicio, fim = intervalo
    with pytest.raises(SystemExit) as saida:
        m.main(["--start", inicio, "--end", fim, modo])
    assert saida.value.code == 2
    assert "a partir de 2011-01" in capsys.readouterr().err
    assert falsos["baixados"] == [] and falsos["enviados"] == []


def test_2011_01_aceito(ambiente, falsos):
    assert m.main(["--start", "2011-01", "--end", "2011-01", "--skip-bigquery"]) == 0
    assert "raw/ano=2011/mes=01/yellow_tripdata_2011-01.parquet" in falsos["enviados"]


def test_sem_variaveis_de_ambiente(monkeypatch, falsos):
    for var in AMBIENTE:
        monkeypatch.delenv(var, raising=False)
    assert m.main(["--start", "2024-01", "--end", "2024-01", "--skip-bigquery"]) == 1
    assert falsos["baixados"] == []


# ---------------------------------------------------------------- com BigQuery (funções de carga falsas)


@pytest.fixture
def bq_falso(monkeypatch):
    """Troca as funções de ingestion.bigquery_load por gravadores; `falhar` faz uma etapa levantar erro."""
    estado = {"chamadas": [], "logs": [], "falhar": set(), "versoes": {"h": "v1"}, "linhas_bronze": None}

    def etapa(nome, retorno=None):
        def funcao(cliente, config, *args):
            estado["chamadas"].append((nome, *[a.isoformat()[:7] for a in args if isinstance(a, date)]))
            if nome in estado["falhar"]:
                raise RuntimeError(f"{nome} falhou")
            return retorno(*args) if callable(retorno) else retorno
        return funcao

    monkeypatch.setattr(m.bigquery, "Client", lambda project, location: object())
    monkeypatch.setattr(m.bq, "versoes_conhecidas", etapa("versoes", lambda: estado["versoes"]))
    monkeypatch.setattr(m.bq, "carregar_zonas", etapa("zonas", 1))
    monkeypatch.setattr(m.bq, "gravar_catalogo", etapa("catalogo"))
    monkeypatch.setattr(m.bq, "carregar_bronze", etapa("bronze", lambda mes, caminho: estado["linhas_bronze"] or 3))
    monkeypatch.setattr(m.bq, "transformar_silver", etapa("silver"))
    monkeypatch.setattr(m.bq, "contar_silver", etapa("contagem", lambda mes: (3, 1)))
    monkeypatch.setattr(m.bq, "reconstruir_gold", etapa("gold completo"))

    def atualizar_gold(cliente, config, meses):
        estado["chamadas"].append(("gold", *[f"{mes:%Y-%m}" for mes in meses]))
        if "gold" in estado["falhar"]:
            raise RuntimeError("gold falhou")
        if "gold incompatível" in estado["falhar"]:
            raise m.bq.GoldIncompativel("reconstrua com --gold-completo")
        return meses

    monkeypatch.setattr(m.bq, "atualizar_gold", atualizar_gold)
    monkeypatch.setattr(m.bq, "atualizar_consumo", etapa("consumo"))

    def gravar_log(cliente, config, resultado):
        if "log" in estado["falhar"]:
            raise RuntimeError("log falhou")
        estado["logs"].append(resultado)

    monkeypatch.setattr(m.bq, "gravar_log", gravar_log)
    return estado


def _nomes(chamadas):
    return [c[0] for c in chamadas]


def test_fluxo_completo_no_bigquery(ambiente, falsos, bq_falso):
    assert m.main(["--start", "2024-01", "--end", "2024-02"]) == 0
    assert _nomes(bq_falso["chamadas"]) == [
        "versoes", "zonas",
        "catalogo", "bronze", "silver", "contagem",
        "catalogo", "bronze", "silver", "contagem",
        "gold", "consumo",
    ]
    assert [(r.status, r.linhas_arquivo, r.linhas_bronze, r.linhas_silver, r.linhas_descartadas) for r in bq_falso["logs"]] == [
        (Status.SUCESSO, 3, 3, 3, 1),
        (Status.SUCESSO, 3, 3, 3, 1),
    ]


def test_catalogo_vazio_interrompe_antes_de_baixar(ambiente, falsos, bq_falso):
    bq_falso["versoes"] = {}
    assert m.main(["--start", "2024-01", "--end", "2024-01"]) == 1
    assert falsos["baixados"] == [] and _nomes(bq_falso["chamadas"]) == ["versoes"]


def test_coluna_desconhecida_vai_para_avisos(ambiente, falsos, bq_falso):
    falsos["comportamento"] = {"yellow_tripdata_2026-06.parquet": "coluna_nova"}
    assert m.main(["--start", "2026-06", "--end", "2026-06"]) == 0
    [log] = bq_falso["logs"]
    assert log.status is Status.SUCESSO
    assert log.avisos.startswith("COLUNA_DESCONHECIDA: request_source")


def _golds(chamadas):
    return [c for c in chamadas if c[0].startswith("gold")]


def test_gold_incremental_por_padrao_so_com_os_meses_que_deram_certo(ambiente, falsos, bq_falso):
    falsos["comportamento"] = {
        "yellow_tripdata_2022-02.parquet": "indisponivel",
        "yellow_tripdata_2022-03.parquet": "erro",
    }
    assert m.main(["--start", "2022-01", "--end", "2022-04"]) == 1  # 2022-03 falhou
    assert _golds(bq_falso["chamadas"]) == [("gold", "2022-01", "2022-04")]
    assert _nomes(bq_falso["chamadas"])[-2:] == ["gold", "consumo"]  # uma vez, no fim


def test_gold_completo_reconstroi_tudo_uma_vez(ambiente, falsos, bq_falso):
    assert m.main(["--start", "2022-01", "--end", "2022-02", "--gold-completo"]) == 0
    assert _golds(bq_falso["chamadas"]) == [("gold completo",)]


@pytest.mark.parametrize(
    ("argv", "gold"),
    [([], ("gold", "2022-01", "2022-02")), (["--gold-completo"], ("gold completo",))],
)
def test_consumo_uma_vez_depois_do_gold(ambiente, falsos, bq_falso, argv, gold):
    assert m.main(["--start", "2022-01", "--end", "2022-02", *argv]) == 0
    assert bq_falso["chamadas"][-2:] == [gold, ("consumo",)]
    assert _nomes(bq_falso["chamadas"]).count("consumo") == 1


@pytest.mark.parametrize(
    ("argv", "falhar"),
    [
        (["--skip-gold"], set()),
        (["--skip-transform"], set()),
        ([], {"gold"}),
        ([], {"gold incompatível"}),
        (["--gold-completo"], {"gold completo"}),
        ([], {"bronze"}),  # nenhum mês carregado
    ],
)
def test_consumo_nao_roda_sem_gold_novo(ambiente, falsos, bq_falso, argv, falhar):
    bq_falso["falhar"] = falhar
    assert m.main(["--start", "2022-01", "--end", "2022-01", *argv]) == (1 if falhar else 0)
    assert "consumo" not in _nomes(bq_falso["chamadas"])


@pytest.mark.parametrize("mes", ["2011-01", "2019-01", "2026-06"])
def test_mes_fora_de_2022_entra_no_gold_e_no_consumo(ambiente, falsos, bq_falso, mes):
    assert m.main(["--start", mes, "--end", mes]) == 0
    assert bq_falso["chamadas"][-2:] == [("gold", mes), ("consumo",)]


@pytest.mark.parametrize("mes", ["2009-01", "2010-12"])
def test_2009_e_2010_continuam_recusados(ambiente, falsos, bq_falso, mes):
    with pytest.raises(SystemExit) as saida:
        m.main(["--start", mes, "--end", mes])
    assert saida.value.code == 2 and bq_falso["chamadas"] == []


def test_falha_no_consumo_sai_com_erro(ambiente, falsos, bq_falso):
    bq_falso["falhar"] = {"consumo"}
    assert m.main(["--start", "2022-01", "--end", "2022-01"]) == 1
    assert [r.status for r in bq_falso["logs"]] == [Status.SUCESSO]


@pytest.mark.parametrize(
    ("argv", "listado"),
    [(["--start", "2022-01", "--end", "2022-01"], True), (["--start", "2022-01", "--end", "2022-01", "--skip-gold"], False),
     (["--start", "2026-06", "--end", "2026-06"], True)],
)
def test_dry_run_lista_o_consumo(ambiente, falsos, caplog, argv, listado):
    caplog.set_level("INFO", logger="ingestion")
    assert m.main([*argv, "--dry-run"]) == 0
    assert ("agg_q2_um_dia, agg_q3_por_pagamento" in caplog.text) is listado


def test_gold_incompativel_sai_com_erro_sem_reconstruir(ambiente, falsos, bq_falso, caplog):
    bq_falso["falhar"] = {"gold incompatível"}
    assert m.main(["--start", "2022-01", "--end", "2022-01"]) == 1
    assert _golds(bq_falso["chamadas"]) == [("gold", "2022-01")]  # não cai sozinho na reconstrução completa
    assert "--gold-completo" in caplog.text
    assert [r.status for r in bq_falso["logs"]] == [Status.SUCESSO]


def test_gold_completo_que_falha_sai_com_erro(ambiente, falsos, bq_falso):
    bq_falso["falhar"] = {"gold completo"}
    assert m.main(["--start", "2022-01", "--end", "2022-01", "--gold-completo"]) == 1


def test_gold_completo_sem_mes_carregado_nao_reconstroi(ambiente, falsos, bq_falso):
    falsos["comportamento"] = {"yellow_tripdata_2022-01.parquet": "indisponivel"}
    assert m.main(["--start", "2022-01", "--end", "2022-01", "--gold-completo"]) == 0
    assert _golds(bq_falso["chamadas"]) == []


@pytest.mark.parametrize("pular", ["--skip-gold", "--skip-transform", "--skip-bigquery"])
def test_gold_completo_nao_combina_com_skip(pular):
    with pytest.raises(SystemExit) as saida:
        m._parse_args(["--start", "2022-01", "--end", "2022-01", "--gold-completo", pular], hoje=date(2026, 12, 2))
    assert saida.value.code == 2


@pytest.mark.parametrize(
    ("argv", "esperado"),
    [
        (["--start", "2022-01", "--end", "2022-02"], "agg_corridas_dia (DELETE + INSERT de 2022-01, 2022-02)"),
        (["--start", "2022-12", "--end", "2023-01"], "agg_corridas_dia (DELETE + INSERT de 2022-12, 2023-01)"),
        (["--start", "2026-06", "--end", "2026-06"], "agg_corridas_dia (DELETE + INSERT de 2026-06)"),
        (["--start", "2022-01", "--end", "2022-01", "--gold-completo"], "agg_corridas_dia (CREATE OR REPLACE da tabela inteira)"),
    ],
)
def test_dry_run_diz_como_o_gold_seria_montado(ambiente, falsos, caplog, argv, esperado):
    caplog.set_level("INFO", logger="ingestion")
    assert m.main([*argv, "--dry-run"]) == 0
    assert esperado in caplog.text


def test_falha_no_bronze_grava_log_e_nao_monta_gold(ambiente, falsos, bq_falso):
    bq_falso["falhar"] = {"bronze"}
    assert m.main(["--start", "2024-01", "--end", "2024-01"]) == 1
    [log] = bq_falso["logs"]
    assert log.status is Status.FALHA and log.mensagem_erro == "RuntimeError: bronze falhou"
    assert "silver" not in _nomes(bq_falso["chamadas"]) and "gold" not in _nomes(bq_falso["chamadas"])


def test_contagem_divergente_falha_o_mes(ambiente, falsos, bq_falso):
    bq_falso["linhas_bronze"] = 2  # o arquivo tem 3
    assert m.main(["--start", "2024-01", "--end", "2024-01"]) == 1
    [log] = bq_falso["logs"]
    assert log.mensagem_erro == "ContagemDivergente: linhas_bronze=2 diferente de linhas_arquivo=3"


def test_mes_indisponivel_grava_log_sem_carga(ambiente, falsos, bq_falso):
    falsos["comportamento"] = {"yellow_tripdata_2024-02.parquet": "indisponivel"}
    assert m.main(["--start", "2024-01", "--end", "2024-02"]) == 0
    assert [r.status for r in bq_falso["logs"]] == [Status.SUCESSO, Status.INDISPONIVEL]
    assert _nomes(bq_falso["chamadas"]).count("bronze") == 1


def test_so_indisponivel_nao_monta_gold(ambiente, falsos, bq_falso):
    falsos["comportamento"] = {"yellow_tripdata_2024-01.parquet": "indisponivel"}
    assert m.main(["--start", "2024-01", "--end", "2024-01"]) == 0
    assert "gold" not in _nomes(bq_falso["chamadas"])


def test_skip_transform_so_bronze_e_catalogo(ambiente, falsos, bq_falso):
    assert m.main(["--start", "2024-01", "--end", "2024-01", "--skip-transform"]) == 0
    assert _nomes(bq_falso["chamadas"]) == ["versoes", "zonas", "catalogo", "bronze"]
    [log] = bq_falso["logs"]
    assert (log.linhas_bronze, log.linhas_silver) == (3, None)


def test_skip_gold(ambiente, falsos, bq_falso):
    assert m.main(["--start", "2024-01", "--end", "2024-01", "--skip-gold"]) == 0
    assert "gold" not in _nomes(bq_falso["chamadas"]) and "silver" in _nomes(bq_falso["chamadas"])


def test_falha_no_gold_sai_com_erro(ambiente, falsos, bq_falso):
    bq_falso["falhar"] = {"gold"}
    assert m.main(["--start", "2024-01", "--end", "2024-01"]) == 1
    assert [r.status for r in bq_falso["logs"]] == [Status.SUCESSO]


def test_falha_ao_gravar_log_sai_com_erro(ambiente, falsos, bq_falso):
    bq_falso["falhar"] = {"log"}
    assert m.main(["--start", "2024-01", "--end", "2024-02"]) == 1
    assert _nomes(bq_falso["chamadas"]).count("bronze") == 2  # segue para os outros meses


def test_skip_bigquery_nao_cria_cliente(ambiente, falsos, monkeypatch):
    def proibido(**kwargs):
        raise AssertionError("não devia criar cliente do BigQuery")

    monkeypatch.setattr(m.bigquery, "Client", proibido)
    assert m.main(["--start", "2024-01", "--end", "2024-01", "--skip-bigquery"]) == 0


def test_dry_run_lista_etapas_do_bigquery(ambiente, falsos, caplog):
    caplog.set_level("INFO", logger="ingestion")
    assert m.main(["--start", "2022-01", "--end", "2022-01", "--dry-run"]) == 0
    texto = caplog.text
    assert "p.br.yellow_trips_202201" in texto and "p.si.yellow_trips" in texto and "p.go.agg_corridas_dia" in texto
