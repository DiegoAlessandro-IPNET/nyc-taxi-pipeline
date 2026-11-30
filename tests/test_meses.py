from datetime import date

import pytest

from ingestion.meses import formatar_faixas, iterar_meses, parse_mes, url_origem


def test_parse_mes_valido():
    assert parse_mes("2024-01") == date(2024, 1, 1)


@pytest.mark.parametrize("texto", ["2024-1", "2024/01", "2024-13", "2024-00", "jan-2024"])
def test_parse_mes_invalido(texto):
    with pytest.raises(ValueError):
        parse_mes(texto)


def test_iterar_meses_inclusivo_com_virada_de_ano():
    meses = list(iterar_meses(date(2023, 11, 1), date(2024, 2, 1)))
    assert meses == [date(2023, 11, 1), date(2023, 12, 1), date(2024, 1, 1), date(2024, 2, 1)]


def test_iterar_meses_inicio_depois_do_fim():
    with pytest.raises(ValueError):
        list(iterar_meses(date(2024, 2, 1), date(2024, 1, 1)))


def test_formatar_faixas():
    meses = [date(2023, 1, 1), date(2023, 2, 1), date(2023, 3, 1), date(2023, 5, 1), date(2023, 12, 1), date(2024, 1, 1)]
    assert formatar_faixas(meses) == "2023-01..2023-03, 2023-05, 2023-12..2024-01"
    assert formatar_faixas([]) == "-"


def test_url_origem():
    assert url_origem(date(2024, 1, 1)) == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
    )
