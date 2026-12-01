"""Testes do catálogo de schemas, sem acesso à rede (Parquet minúsculos em tmp_path)."""

from datetime import date
from unittest import mock

import aiohttp
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import schema_catalog as sc
from ingestion.meses import MesIndisponivel, OrigemBloqueada
from ingestion.schema_catalog import Coluna


@pytest.fixture(autouse=True)
def sem_pausa(monkeypatch):
    monkeypatch.setattr(sc, "PAUSA_ENTRE_MESES_S", 0)


def _gravar_parquet(caminho, colunas: dict[str, pa.DataType], linhas: int = 3) -> str:
    tabela = pa.table({nome: pa.array([None] * linhas, type=tipo) for nome, tipo in colunas.items()})
    pq.write_table(tabela, caminho)
    return str(caminho)


SCHEMA_A = {"VendorID": pa.int64(), "passenger_count": pa.float64(), "airport_fee": pa.float64()}
SCHEMA_B = {"VendorID": pa.int64(), "passenger_count": pa.float64(), "Airport_fee": pa.float64()}
SCHEMA_C = {"VendorID": pa.int64(), "pickup_latitude": pa.float64()}


# ---------------------------------------------------------------- hash e versões


def test_hash_ignora_ordem_das_colunas():
    a = [Coluna("x", "int64"), Coluna("y", "double")]
    assert sc.calcular_hash(a) == sc.calcular_hash(list(reversed(a)))


def test_hash_diferencia_grafia_e_tipo():
    base = sc.calcular_hash([Coluna("airport_fee", "double")])
    assert base != sc.calcular_hash([Coluna("Airport_fee", "double")])
    assert base != sc.calcular_hash([Coluna("airport_fee", "int64")])


def test_atribuir_versao_so_acrescenta():
    conhecidas = {"h1": "v1", "h2": "v2"}
    assert sc.atribuir_versao("h1", conhecidas) == "v1"
    assert sc.atribuir_versao("h3", conhecidas) == "v3"
    assert sc.atribuir_versao("h3", conhecidas) == "v3"
    assert conhecidas == {"h1": "v1", "h2": "v2", "h3": "v3"}


def test_atribuir_versao_catalogo_vazio():
    assert sc.atribuir_versao("h", {}) == "v1"


# ---------------------------------------------------------------- leitura


def test_ler_schema_arquivo_local(tmp_path):
    caminho = _gravar_parquet(tmp_path / "a.parquet", SCHEMA_A, linhas=5)
    schema, linhas = sc.ler_schema(caminho)
    assert linhas == 5
    assert sc.colunas_de(schema) == (
        Coluna("VendorID", "int64"),
        Coluna("passenger_count", "double"),
        Coluna("airport_fee", "double"),
    )


def test_ler_schema_arquivo_inexistente_vira_indisponivel(tmp_path):
    with pytest.raises(sc.MesIndisponivel):
        sc.ler_schema(str(tmp_path / "nao_existe.parquet"))


def _erro_http(status: int) -> aiohttp.ClientResponseError:
    return aiohttp.ClientResponseError(mock.Mock(), (), status=status)


@pytest.mark.parametrize(
    ("erro", "esperado"),
    [
        (_erro_http(403), True),
        (_erro_http(404), True),
        (_erro_http(500), False),
        (FileNotFoundError("url"), True),
        (TimeoutError(), False),
    ],
)
def test_eh_indisponivel(erro, esperado):
    assert sc.eh_indisponivel(erro) is esperado


def test_eh_indisponivel_olha_a_causa_do_fsspec():
    # o fsspec embrulha a falha do HEAD/GET em FileNotFoundError "from" o erro original
    for causa, esperado in [(_erro_http(403), True), (TimeoutError(), False)]:
        erro = FileNotFoundError("url")
        erro.__cause__ = causa
        assert sc.eh_indisponivel(erro) is esperado


# ---------------------------------------------------------------- CSV e CLI


def test_csv_ida_e_volta(tmp_path):
    caminho = _gravar_parquet(tmp_path / "a.parquet", SCHEMA_A)
    entrada = sc.catalogar_mes(date(2023, 1, 1), {}, url=caminho)
    destino = tmp_path / "catalogo.csv"
    sc.gravar_csv(destino, [entrada])
    assert sc.carregar_csv(destino) == [entrada]


@pytest.fixture
def origem_local(tmp_path, monkeypatch):
    """Substitui a CDN da TLC por arquivos locais: 2023-01 e 02 com schema A, 03 com B."""
    pasta = tmp_path / "origem"
    pasta.mkdir()
    for mes, schema in [("2023-01", SCHEMA_A), ("2023-02", SCHEMA_A), ("2023-03", SCHEMA_B)]:
        _gravar_parquet(pasta / f"yellow_tripdata_{mes}.parquet", schema)
    monkeypatch.setattr(sc, "url_origem", lambda mes: str(pasta / sc.nome_arquivo(mes)))
    return pasta


def _versoes(caminho_csv):
    return {e.mes_referencia.isoformat()[:7]: e.schema_version for e in sc.carregar_csv(caminho_csv)}


def test_main_rodar_duas_vezes_nao_duplica(origem_local, tmp_path):
    saida = tmp_path / "saida"
    args = ["--start", "2023-01", "--end", "2023-03", "--out", str(saida)]
    assert sc.main(args) == 0
    primeira = _versoes(saida / sc.ARQUIVO_CSV)
    assert primeira == {"2023-01": "v1", "2023-02": "v1", "2023-03": "v2"}

    assert sc.main(args) == 0
    assert _versoes(saida / sc.ARQUIVO_CSV) == primeira
    assert "| v2 |" in (saida / sc.ARQUIVO_RELATORIO).read_text(encoding="utf-8")


def test_main_mes_antigo_depois_nao_renumera(origem_local, tmp_path):
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2023-01", "--end", "2023-03", "--out", str(saida)]) == 0
    _gravar_parquet(origem_local / "yellow_tripdata_2015-01.parquet", SCHEMA_C)

    assert sc.main(["--start", "2015-01", "--end", "2015-01", "--out", str(saida)]) == 0
    assert _versoes(saida / sc.ARQUIVO_CSV) == {
        "2015-01": "v3",
        "2023-01": "v1",
        "2023-02": "v1",
        "2023-03": "v2",
    }


def test_main_mes_indisponivel_nao_e_falha(origem_local, tmp_path):
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2023-03", "--end", "2023-04", "--out", str(saida)]) == 0
    assert list(_versoes(saida / sc.ARQUIVO_CSV)) == ["2023-03"]
    relatorio = (saida / sc.ARQUIVO_RELATORIO).read_text(encoding="utf-8")
    assert "Indisponíveis na TLC (403/404): 2023-04" in relatorio


def test_main_arquivo_corrompido_e_falha(origem_local, tmp_path):
    (origem_local / "yellow_tripdata_2023-04.parquet").write_bytes(b"isto nao e parquet")
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2023-03", "--end", "2023-04", "--out", str(saida)]) == 1
    relatorio = (saida / sc.ARQUIVO_RELATORIO).read_text(encoding="utf-8")
    assert "Falha em 2023-04" in relatorio


def test_main_mes_antes_de_2011_so_avisa(origem_local, tmp_path, caplog):
    # ferramenta de diagnóstico: cataloga, mas avisa que o mês está fora do escopo do pipeline
    _gravar_parquet(origem_local / "yellow_tripdata_2010-12.parquet", SCHEMA_C)
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2010-12", "--end", "2010-12", "--out", str(saida)]) == 0
    assert list(_versoes(saida / sc.ARQUIVO_CSV)) == ["2010-12"]
    assert "fora do escopo" in caplog.text


def test_ler_schema_http_403_confere_controle(monkeypatch):
    def rodape(url):
        raise MesIndisponivel(url)

    def bloqueada(url):
        raise OrigemBloqueada(url)

    monkeypatch.setattr(sc, "_ler_rodape", rodape)
    monkeypatch.setattr(sc, "confirmar_indisponivel", bloqueada)
    with pytest.raises(OrigemBloqueada):
        sc.ler_schema("https://cdn.exemplo/yellow_tripdata_2023-04.parquet")
    with pytest.raises(MesIndisponivel):  # caminho local: não há CDN para conferir
        sc.ler_schema("/tmp/nao_existe.parquet")


def test_main_origem_bloqueada_interrompe(origem_local, tmp_path, monkeypatch):
    tentados = []
    original = sc.catalogar_mes

    def catalogar(mes, versoes):
        tentados.append(sc.formatar_mes(mes))
        if mes == date(2023, 2, 1):
            raise OrigemBloqueada("cdn")
        return original(mes, versoes)

    monkeypatch.setattr(sc, "catalogar_mes", catalogar)
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2023-01", "--end", "2023-04", "--out", str(saida)]) == 1
    assert tentados == ["2023-01", "2023-02"]  # não insiste nos meses seguintes
    assert list(_versoes(saida / sc.ARQUIVO_CSV)) == ["2023-01"]
    relatorio = (saida / sc.ARQUIVO_RELATORIO).read_text(encoding="utf-8")
    assert "Falha em 2023-02: `OrigemBloqueada" in relatorio
    assert "não lidos: 2023-03..2023-04" in relatorio
    assert "Indisponíveis" not in relatorio  # o bloqueio não vira "indisponível"


def test_main_pausa_entre_meses(origem_local, tmp_path, monkeypatch):
    pausas = []
    monkeypatch.setattr(sc.time, "sleep", pausas.append)
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2023-01", "--end", "2023-03", "--out", str(saida), "--pausa", "2.5"]) == 0
    assert pausas == [2.5, 2.5]  # entre os meses, não antes do primeiro


# ---------------------------------------------------------------- relatório


def test_diferencas_entre_schemas():
    antes = [Coluna("VendorID", "int64"), Coluna("airport_fee", "null"), Coluna("pickup_latitude", "double")]
    depois = [Coluna("VendorID", "int32"), Coluna("Airport_fee", "double"), Coluna("cbd_congestion_fee", "double")]
    assert sc.diferencas_entre(antes, depois) == [
        "`VendorID`: int64 → int32",
        "grafia `airport_fee` → `Airport_fee`",
        "`Airport_fee`: null (vazia) → double",
        "sai `pickup_latitude` (double)",
        "entra `cbd_congestion_fee` (double)",
    ]
    assert sc.diferencas_entre(antes, antes) == []


def test_relatorio_tem_diferencas_e_colunas_por_periodo(origem_local, tmp_path):
    saida = tmp_path / "saida"
    assert sc.main(["--start", "2023-01", "--end", "2023-03", "--out", str(saida)]) == 0
    relatorio = (saida / sc.ARQUIVO_RELATORIO).read_text(encoding="utf-8")
    assert "- **v1 → v2:** grafia `airport_fee` → `Airport_fee`" in relatorio
    assert "| `airportfee` | airport_fee: 2023-01..2023-02<br>Airport_fee: 2023-03 | double: 2023-01..2023-03 | – |" in relatorio
