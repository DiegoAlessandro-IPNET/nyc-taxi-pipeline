"""O dashboard dá as mesmas respostas para um período, qualquer que seja o resto do gold.

Roda o SQL do repositório em dados sintéticos (tests/motor_local.py), sem BigQuery. A mesma
prova com os arquivos reais da TLC está em test_periodo_tlc.py.
"""

import random
from datetime import date, datetime, timedelta

import pyarrow as pa
import pytest

from ingestion.gold_sql import TABELAS_CONSUMO
from ingestion.meses import somar_meses
from tests.motor_local import COLUNAS_SILVER, CONSULTAS, MotorLocal, mesmas_linhas

ANO = (date(2022, 1, 1), date(2022, 12, 1))
MESES_2022 = [date(2022, m, 1) for m in range(1, 13)]
FORA_DE_2022 = [date(2011, 1, 1), date(2019, 1, 1), date(2023, 1, 1), date(2026, 6, 1)]
CORRIDAS_POR_MES = 400
# Nomes repetidos em zonas diferentes, como no lookup da TLC.
ZONAS = {56: ("Corona", "Queens"), 57: ("Corona", "Queens"), 132: ("JFK Airport", "Queens"), 161: ("Midtown Center", "Manhattan"),
         236: ("Upper East Side North", "Manhattan"), 237: ("Upper East Side South", "Manhattan"),
         264: ("N/A", "Unknown"), 265: ("Outside of NYC", "N/A")}
# Na ordem de COLUNAS_SILVER.
SCHEMA_SILVER = pa.schema([
    ("mes_referencia", pa.date32()), ("pickup_datetime", pa.timestamp("us")), ("dropoff_datetime", pa.timestamp("us")),
    ("payment_type", pa.int64()), ("pu_location_id", pa.int64()), ("do_location_id", pa.int64()),
    ("do_borough", pa.string()), ("do_zone", pa.string()), ("total_amount", pa.float64()), ("trip_distance", pa.float64()),
])


def _corridas(mes: date, sorteio: random.Random) -> list[tuple]:
    """Corridas do arquivo de um mês, com os problemas que os arquivos da TLC têm."""
    inicio_mes = datetime(mes.year, mes.month, 1)
    dias = (somar_meses(mes, 1) - mes).days
    linhas = []
    for numero in range(CORRIDAS_POR_MES):
        pickup = inicio_mes + timedelta(days=sorteio.randrange(dias), seconds=sorteio.randrange(86400))
        if numero % 40 == 0:  # data errada: outro ano, o dia da Q2 ou o mês vizinho
            pickup = sorteio.choice([datetime(2008, 12, 31, 23), datetime(2022, 1, 15, 12), datetime(2022, 7, 4), inicio_mes - timedelta(hours=1)])
        if numero % 25 == 0 and mes == date(2022, 1, 1):
            pickup = datetime(2022, 1, 15, 8)
        dropoff = pickup + timedelta(seconds=sorteio.choice([-60, 0, 59, 60, 900, 10800, 10801]))
        destino = sorteio.choice(list(ZONAS))
        zona, borough = ZONAS[destino]
        linhas.append((
            mes,
            None if numero == 7 else pickup,
            None if numero == 11 else dropoff,
            sorteio.choice([None, 0, 1, 1, 1, 2, 2, 3, 4]),
            sorteio.choice([1, 100, 263, 264, None]),
            destino, borough, zona,
            sorteio.choice([None, -10.5, 0.0, 7.35, 23.1, 88.88]),
            sorteio.choice([None, 0.0, 0.7, 3.14, 250000.0]),
        ))
    return linhas


def _inserir(motor: MotorLocal, linhas: list[tuple]) -> None:
    lote = pa.table(dict(zip(SCHEMA_SILVER.names, map(list, zip(*linhas, strict=True)), strict=True)), schema=SCHEMA_SILVER)
    motor.con.register("lote", lote)
    motor.con.execute("INSERT INTO p.s.yellow_trips SELECT * FROM lote")


@pytest.fixture
def motor(tmp_path):
    """Silver com 2022 e quatro meses de outros anos; gold e consumo só com 2022."""
    motor = MotorLocal(tmp_path)
    motor.con.execute(f"CREATE TABLE p.s.yellow_trips ({COLUNAS_SILVER})")
    sorteio = random.Random(20220115)
    for mes in MESES_2022:
        _inserir(motor, _corridas(mes, sorteio))
    motor.montar_gold_completo()
    motor.montar_consumo()
    for mes in FORA_DE_2022:
        _inserir(motor, _corridas(mes, sorteio))
    return motor


def _carregar_outros_anos(motor):
    motor.atualizar_gold(FORA_DE_2022)
    motor.montar_consumo()


@pytest.mark.parametrize("consulta", CONSULTAS)
def test_filtro_em_2022_igual_a_silver(motor, consulta):
    _carregar_outros_anos(motor)
    consumo, silver = motor.consulta(consulta, *ANO), motor.consulta(consulta, *ANO, silver=True)
    assert silver and mesmas_linhas(consumo, silver), f"consumo={consumo}\nsilver={silver}"


def test_carregar_outros_meses_nao_muda_o_filtro_em_2022(motor):
    antes = motor.respostas(*ANO)
    tamanhos = {t: motor.con.execute(f"SELECT COUNT(*) FROM p.g.{t}").fetchone()[0] for t in TABELAS_CONSUMO}
    _carregar_outros_anos(motor)
    for tabela, linhas in tamanhos.items():  # os outros meses entraram mesmo
        assert motor.con.execute(f"SELECT COUNT(*) FROM p.g.{tabela}").fetchone()[0] > linhas
    depois = motor.respostas(*ANO)
    assert all(mesmas_linhas(antes[c], depois[c]) for c in CONSULTAS)


@pytest.mark.parametrize(
    ("inicio", "fim"),
    [
        (date(2011, 1, 1), date(2011, 1, 1)),
        (date(2019, 1, 1), date(2019, 1, 1)),
        (date(2022, 3, 1), date(2022, 5, 1)),
        (date(2022, 12, 1), date(2023, 1, 1)),
        (date(2011, 1, 1), date(2026, 12, 1)),  # tudo o que está carregado
    ],
)
def test_qualquer_periodo_igual_a_silver(motor, inicio, fim):
    _carregar_outros_anos(motor)
    consumo, silver = motor.respostas(inicio, fim), motor.respostas(inicio, fim, silver=True)
    for consulta in CONSULTAS:
        assert mesmas_linhas(consumo[consulta], silver[consulta]), f"{consulta}: {consumo[consulta]} != {silver[consulta]}"


def test_periodo_sem_meses_carregados_fica_vazio(motor):
    # Só o consumo: no DuckDB, COUNTIF sem linhas dá NULL (no BigQuery, 0).
    _carregar_outros_anos(motor)
    respostas = motor.respostas(date(2015, 1, 1), date(2015, 12, 1))
    assert respostas["q3_por_pagamento.sql"] == respostas["q6_destinos.sql"] == []
    assert respostas["q4_corridas_invalidas.sql"] == [(0,) * 7]


def test_incremental_igual_a_reconstrucao_completa(motor):
    _carregar_outros_anos(motor)
    motor.atualizar_gold([date(2019, 1, 1)])  # de novo: não duplica
    motor.montar_consumo()
    incremental = motor.respostas(date(2011, 1, 1), date(2026, 12, 1))
    motor.montar_gold_completo()
    motor.montar_consumo()
    completo = motor.respostas(date(2011, 1, 1), date(2026, 12, 1))
    assert all(mesmas_linhas(incremental[c], completo[c]) for c in CONSULTAS)


@pytest.mark.parametrize("tabela", ["agg_q2_um_dia", "agg_q4_corridas_invalidas"])  # sem filtro de coluna
def test_consumo_tem_todas_as_corridas_de_cada_mes(motor, tabela):
    _carregar_outros_anos(motor)
    por_mes = motor.con.execute(
        f"SELECT CAST(date_trunc('month', data_referencia) AS DATE), SUM(corridas) FROM p.g.{tabela} GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert por_mes == [(mes, CORRIDAS_POR_MES) for mes in sorted([*MESES_2022, *FORA_DE_2022])]


def test_data_errada_fica_no_primeiro_dia_do_mes_do_arquivo(motor):
    # Arquivo de 2019-01 com embarque "em 2022": conta em 2019-01, e não na Q2 nem em 2022.
    errada = (date(2019, 1, 1), datetime(2022, 1, 15, 9), datetime(2022, 1, 15, 9, 20), 1, 161, 161, "Manhattan", "Midtown Center", 1.0, 1.0)
    antes = motor.respostas(*ANO)
    motor.con.execute("DELETE FROM p.s.yellow_trips WHERE mes_referencia = DATE '2019-01-01'")
    _inserir(motor, [errada])
    motor.atualizar_gold([date(2019, 1, 1)])
    motor.montar_consumo()
    assert motor.con.execute(
        "SELECT data_referencia, corridas FROM p.g.agg_q2_um_dia WHERE data_referencia < DATE '2022-01-01'"
    ).fetchall() == [(date(2019, 1, 1), 1)]
    depois = motor.respostas(*ANO)
    assert all(mesmas_linhas(antes[c], depois[c]) for c in CONSULTAS)


def test_filtrar_pelo_dia_do_embarque_nao_daria_as_respostas_do_ano(motor):
    # Por que existe data_referencia: com o dia cru, as corridas com data errada saem do período.
    por_dia = "SELECT SUM(corridas) FROM p.g.agg_corridas_dia WHERE dia BETWEEN DATE '2022-01-01' AND DATE '2022-12-31'"
    por_data = "SELECT SUM(corridas) FROM p.g.agg_q4_corridas_invalidas WHERE data_referencia BETWEEN DATE '2022-01-01' AND DATE '2022-12-31'"
    assert motor.con.execute(por_data).fetchone()[0] == CORRIDAS_POR_MES * 12
    assert motor.con.execute(por_dia).fetchone()[0] < CORRIDAS_POR_MES * 12
