"""Com os arquivos reais da TLC, o filtro em 2022 reproduz as respostas da entrega.

Roda o SQL do repositório no DuckDB, sem GCP e sem cota, sobre os 12 Parquet de 2022 (uns
620 MB, fora do repositório). Baixar os arquivos com pausa entre eles (a CDN bloqueia rajadas):

    for m in 01 02 03 04 05 06 07 08 09 10 11 12; do
      curl -fO --output-dir <pasta> https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2022-$m.parquet; sleep 3
    done
    curl -fO --output-dir <pasta> https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
    TLC_PARQUET=<pasta> pytest -m tlc

Com algum mês fora de 2022 na pasta (ex.: 2019-01), confere também que ele entra no gold sem
mudar as respostas de 2022.
"""

import os
from datetime import date
from pathlib import Path

import pytest

from ingestion.meses import nome_arquivo, parse_mes
from tests.motor_local import CONSULTAS, MotorLocal, mesmas_linhas

PASTA = Path(os.environ.get("TLC_PARQUET", ""))
pytestmark = [
    pytest.mark.tlc,
    pytest.mark.skipif("TLC_PARQUET" not in os.environ, reason="defina TLC_PARQUET com a pasta dos Parquet da TLC"),
]

ANO = (date(2022, 1, 1), date(2022, 12, 1))
MESES_2022 = [date(2022, m, 1) for m in range(1, 13)]

# Respostas da entrega (docs/schema/gold_agg_corridas_dia.md): as mesmas do BigQuery em 02/12/2026.
Q2 = (88704, 1608275.65, 8.8323862509)
Q3 = [
    (1, 30085763, 677125686.77, 22.506515349802),
    (2, 7763339, 141426026.94, 18.217164926071),
    (0, 1368303, 39130430.86, 28.597781967883),
    (4, 244364, -234453.57, -0.959443985202),
    (3, 194323, 1950191.54, 10.035824580725),
    (5, 6, 62.65, 10.441666666667),
]
Q4 = (1657120, 574059, 262015, 32035, 593414, 564258, 431714)
Q6 = [
    ("Upper East Side North", "Manhattan", 1695273),
    ("Upper East Side South", "Manhattan", 1613062),
    ("Midtown Center", "Manhattan", 1447852),
    ("Murray Hill", "Manhattan", 1167949),
    ("Times Sq/Theatre District", "Manhattan", 1167077),
]


def _ver(linhas):
    return [tuple(pytest.approx(v, rel=1e-9) if isinstance(v, float) else v for v in linha) for linha in linhas]


@pytest.fixture(scope="module")
def motor(tmp_path_factory):
    motor = MotorLocal(tmp_path_factory.mktemp("duckdb"))
    arquivos = [str(PASTA / nome_arquivo(mes)) for mes in _meses()]
    motor.con.execute(f"CREATE TABLE p.s.zonas AS SELECT * FROM read_csv('{PASTA / 'taxi_zone_lookup.csv'}', nullstr='')")
    motor.con.execute(f"""
        CREATE VIEW p.s.yellow_trips AS
        SELECT
          CAST(regexp_extract(filename, '(\\d{{4}}-\\d{{2}})', 1) || '-01' AS DATE) AS mes_referencia,
          tpep_pickup_datetime AS pickup_datetime, tpep_dropoff_datetime AS dropoff_datetime,
          CAST(payment_type AS BIGINT) AS payment_type,
          CAST(PULocationID AS BIGINT) AS pu_location_id, CAST(DOLocationID AS BIGINT) AS do_location_id,
          z.Borough AS do_borough, z.Zone AS do_zone, total_amount, trip_distance
        FROM read_parquet({arquivos}, filename = true, union_by_name = true) AS t
        LEFT JOIN p.s.zonas AS z ON z.LocationID = t.DOLocationID""")
    return motor


def _meses():
    meses = sorted(parse_mes(p.stem.removeprefix("yellow_tripdata_")) for p in PASTA.glob("yellow_tripdata_*.parquet"))
    assert set(MESES_2022) <= set(meses), f"faltam arquivos de 2022 em {PASTA}"
    return meses


@pytest.fixture(scope="module")
def respostas(motor):
    """Respostas de 2022 com o gold só de 2022 e, se houver outros arquivos, com eles também."""
    fora = [m for m in _meses() if m not in MESES_2022]
    # Gold vazio com o schema certo e, depois, só a carga incremental, como no pipeline.
    motor.montar_gold_completo()
    motor.con.execute("DELETE FROM p.g.agg_corridas_dia")
    resultado = {}
    for nome, meses in (("só 2022", MESES_2022), ("com outros meses", fora)):
        if meses:
            motor.atualizar_gold(meses)
            motor.montar_consumo()
        resultado[nome] = motor.respostas(*ANO)
    resultado["linhas"] = motor.con.execute("SELECT COUNT(*) FROM p.g.agg_corridas_dia WHERE year(mes_referencia) = 2022").fetchone()[0]
    resultado["fora"] = fora
    return resultado


@pytest.mark.parametrize("cenario", ["só 2022", "com outros meses"])
def test_filtro_em_2022_reproduz_as_respostas_da_entrega(respostas, cenario):
    r = respostas[cenario]
    assert r["q2_um_dia.sql"] == _ver([Q2])
    assert r["q3_por_pagamento.sql"] == _ver(Q3)
    assert r["q4_corridas_invalidas.sql"] == [Q4]
    assert r["q6_destinos.sql"] == Q6


def test_gold_de_2022_com_as_linhas_do_bigquery(respostas):
    assert respostas["linhas"] == 316087


def test_consumo_de_todos_os_meses_igual_a_silver(motor, respostas):
    for mes in respostas["fora"]:
        consumo, silver = motor.respostas(mes, mes), motor.respostas(mes, mes, silver=True)
        assert all(mesmas_linhas(consumo[c], silver[c]) for c in CONSULTAS)
        assert consumo["q4_corridas_invalidas.sql"][0][0] > 0
