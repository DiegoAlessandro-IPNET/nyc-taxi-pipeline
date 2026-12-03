"""O pipeline inteiro com um Parquet real da TLC de cada época, sem GCP e sem cota.

Um mês por versão do catálogo, mais o maior mês com coluna vazia (2012-03). São uns 1,3 GB,
fora do repositório; baixar com pausa, porque a CDN bloqueia rajadas:

    for m in 2011-01 2012-03 2014-08 2015-01 2018-06 2018-07 2019-01 2022-01 2023-01 2024-01 2025-01 2026-06; do
      curl -fO --output-dir <pasta> https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_$m.parquet; sleep 5
    done
    curl -fO --output-dir <pasta> https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
    TLC_EPOCAS=<pasta> pytest -m tlc tests/test_pipeline_tlc.py

Mês que não está na pasta é pulado.
"""

import math
import os
from pathlib import Path

import pytest

from ingestion import main as m
from ingestion.meses import nome_arquivo, parse_mes, tabela_bronze
from ingestion.schema_catalog import carregar_csv, versoes_do_catalogo
from ingestion.silver_sql import COLUNAS_ORIGEM
from tests.gcp_local import montar_pipeline
from tests.motor_local import CONSULTAS, mesmas_linhas

PASTA = Path(os.environ.get("TLC_EPOCAS", ""))
pytestmark = [
    pytest.mark.tlc,
    pytest.mark.skipif("TLC_EPOCAS" not in os.environ, reason="defina TLC_EPOCAS com a pasta dos Parquet de cada época"),
]

RAIZ = Path(__file__).resolve().parents[1]
CATALOGO = {e.mes_referencia: e for e in carregar_csv(RAIZ / "docs/schema/catalogo_schemas.csv")}
EPOCAS = {
    "2011-01": "v1", "2015-01": "v2", "2012-03": "v2", "2018-06": "v3", "2014-08": "v4", "2018-07": "v5",
    "2019-01": "v6", "2022-01": "v7", "2023-01": "v7", "2024-01": "v8", "2025-01": "v9", "2026-06": "v10",
}


def test_um_mes_de_cada_versao_do_catalogo():
    assert set(EPOCAS.values()) == {e.schema_version for e in CATALOGO.values()}


@pytest.mark.parametrize(("texto", "versao"), EPOCAS.items())
def test_mes_real_vai_da_tlc_ao_gold(texto, versao, monkeypatch, tmp_path):
    mes = parse_mes(texto)
    original = PASTA / nome_arquivo(mes)
    if not original.exists():
        pytest.skip(f"falta {original.name} em {PASTA}")
    entrada = CATALOGO[mes]
    bq = montar_pipeline(monkeypatch, tmp_path, PASTA, versoes_do_catalogo(CATALOGO.values()), tmp_path / "bq.duckdb")
    con = bq.motor.con

    assert m.main(["--start", texto, "--end", texto]) == 0
    [log] = bq.logs
    assert log["status"] == "SUCESSO"
    assert log["linhas_arquivo"] == log["linhas_bronze"] == log["linhas_silver"] == entrada.linhas_arquivo
    assert bq.catalogo[mes]["schema_version"] == entrada.schema_version == versao
    assert ("request_source" in (log["avisos"] or "")) == (versao == "v10")
    assert list(bq.tipos_bronze[tabela_bronze(mes)]) == [c.nome for c in entrada.colunas]

    # Cada coluna da silver contra o arquivo original: preenchidas e soma (datas: menor e maior).
    tipos = {c.nome.lower(): c.tipo for c in entrada.colunas}
    for alvo in COLUNAS_ORIGEM:
        medidas = {"DATETIME": "MIN({0}), MAX({0})", "STRING": "COUNT(DISTINCT {0})"}.get(alvo.tipo, "SUM({0})")
        sql = f"SELECT COUNT({{0}}), {medidas} FROM {{1}}"
        silver = con.execute(sql.format(alvo.nome, "p.s.yellow_trips")).fetchone()
        if tipos.get(alvo.origem.lower(), "null") == "null":
            assert silver[0] == 0, alvo.nome
            continue
        arquivo = con.execute(sql.format(f'"{alvo.origem}"', f"read_parquet('{original}')")).fetchone()
        assert silver[0] > 0 and all(
            math.isclose(a, b, rel_tol=1e-9) if isinstance(a, float) else a == b for a, b in zip(silver, arquivo, strict=True)
        ), (alvo.nome, silver, arquivo)

    assert con.execute("SELECT SUM(corridas) FROM p.g.agg_corridas_dia").fetchone() == (entrada.linhas_arquivo,)
    consumo, silver = bq.motor.respostas(mes, mes), bq.motor.respostas(mes, mes, silver=True)
    assert all(mesmas_linhas(consumo[c], silver[c]) for c in CONSULTAS)
    print(f"\n{texto} {versao}: {entrada.linhas_arquivo} corridas, Q4={consumo['q4_corridas_invalidas.sql'][0][0]}, "
          f"gold={con.execute('SELECT COUNT(*) FROM p.g.agg_corridas_dia').fetchone()[0]}, Q6={consumo['q6_destinos.sql'][0]}")
    con.close()
