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
        ["--start", "2024-01", "--end", "2024-01"],  # sem --skip-bigquery (ainda não implementado)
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
