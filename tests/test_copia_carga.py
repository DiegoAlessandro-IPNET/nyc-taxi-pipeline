"""Cópia de carga: só muda o tipo das colunas vazias."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import copia_carga as cc
from tests.gcp_local import tipos_do_load

ORIGINAL = pa.table({
    "VendorID": pa.array([1, 2, None], pa.int64()),
    "tpep_pickup_datetime": pa.array([0, 1, 2], pa.timestamp("us")),
    "passenger_count": pa.array([1.0, None, float("nan")], pa.float64()),
    "airport_fee": pa.nulls(3),
    "store_and_fwd_flag": pa.array(["N", None, "Y"], pa.large_string()),
    "congestion_surcharge": pa.nulls(3),
})


@pytest.fixture
def copiar(tmp_path):
    def _copiar(tabela, **opcoes):
        pq.write_table(tabela, tmp_path / "original.parquet", **opcoes)
        cc.gravar_copia(tmp_path / "original.parquet", tmp_path / "copia.parquet")
        return tmp_path / "original.parquet", tmp_path / "copia.parquet"
    return _copiar


def test_colunas_vazias():
    assert cc.colunas_vazias(ORIGINAL.schema) == ("airport_fee", "congestion_surcharge")
    assert cc.colunas_vazias(pa.schema([("a", pa.int32()), ("b", pa.string())])) == ()


def test_so_as_colunas_vazias_mudam_de_tipo(copiar):
    _, copia = copiar(ORIGINAL)
    lida = pq.read_table(copia)
    assert lida.schema.names == ORIGINAL.schema.names
    for campo in ORIGINAL.schema:
        if pa.types.is_null(campo.type):
            assert lida.schema.field(campo.name).type == pa.int32()
            assert lida[campo.name].null_count == ORIGINAL.num_rows
        else:
            assert lida.schema.field(campo.name).type == campo.type
            assert str(lida[campo.name].to_pylist()) == str(ORIGINAL[campo.name].to_pylist())  # str: NaN == NaN


def test_tipos_fisicos_e_logicos_das_outras_colunas_iguais_aos_do_original(copiar):
    original, copia = (pq.read_metadata(a).schema for a in copiar(ORIGINAL))
    for i in range(len(original)):
        a, b = original.column(i), copia.column(i)
        if str(a.logical_type) == "Null":
            assert (a.physical_type, b.physical_type, b.logical_type.type) == ("INT32", "INT32", "NONE")
        else:
            assert (a.name, a.physical_type, str(a.logical_type)) == (b.name, b.physical_type, str(b.logical_type))


@pytest.mark.parametrize("compressao", ["GZIP", "SNAPPY", "ZSTD"])
def test_copia_com_a_compressao_do_original_e_aceita_no_load(copiar, compressao):
    _, copia = copiar(ORIGINAL, compression=compressao)
    assert pq.read_metadata(copia).row_group(0).column(0).compression == compressao
    assert tipos_do_load(copia)["airport_fee"] == "INT64"


def test_varios_lotes_e_row_groups(copiar, monkeypatch):
    monkeypatch.setattr(cc, "LINHAS_POR_LOTE", 2)
    tabela = pa.table({"id": list(range(7)), "airport_fee": pa.nulls(7)})
    _, copia = copiar(tabela, row_group_size=3)
    assert pq.read_table(copia)["id"].to_pylist() == list(range(7))


def test_arquivo_sem_linhas(copiar):
    _, copia = copiar(ORIGINAL.slice(0, 0))
    assert pq.read_metadata(copia).num_rows == 0
    assert cc.colunas_vazias(pq.read_schema(copia)) == ()
