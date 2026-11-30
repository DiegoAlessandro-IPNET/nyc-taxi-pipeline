"""Mês de referência e nomes/URLs dos arquivos mensais da TLC.

Compartilhado pelo catálogo de schemas e, depois, pela ingestão (download e CLI).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from datetime import date

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

_FORMATO_MES = re.compile(r"^(\d{4})-(\d{2})$")


def parse_mes(texto: str) -> date:
    """Converte 'AAAA-MM' no primeiro dia do mês."""
    encontrado = _FORMATO_MES.match(texto.strip())
    if not encontrado:
        raise ValueError(f"mês inválido: {texto!r} (formato esperado: AAAA-MM)")
    ano, mes = int(encontrado.group(1)), int(encontrado.group(2))
    if not 1 <= mes <= 12:
        raise ValueError(f"mês inválido: {texto!r} (mês deve estar entre 01 e 12)")
    return date(ano, mes, 1)


def formatar_mes(mes: date) -> str:
    """Formata a data como 'AAAA-MM'."""
    return f"{mes.year:04d}-{mes.month:02d}"


def proximo_mes(mes: date) -> date:
    """Primeiro dia do mês seguinte."""
    return date(mes.year + mes.month // 12, mes.month % 12 + 1, 1)


def iterar_meses(inicio: date, fim: date) -> Iterator[date]:
    """Meses de `inicio` a `fim`, inclusivos, em ordem cronológica."""
    if inicio > fim:
        raise ValueError(f"início ({formatar_mes(inicio)}) depois do fim ({formatar_mes(fim)})")
    atual = date(inicio.year, inicio.month, 1)
    while atual <= fim:
        yield atual
        atual = proximo_mes(atual)


def formatar_faixas(meses: Iterable[date]) -> str:
    """Agrupa meses consecutivos em faixas, ex.: '2023-01..2023-06, 2023-09'."""
    ordenados = sorted(set(meses))
    if not ordenados:
        return "-"
    faixas: list[tuple[date, date]] = []
    inicio = fim = ordenados[0]
    for mes in ordenados[1:]:
        if mes == proximo_mes(fim):
            fim = mes
            continue
        faixas.append((inicio, fim))
        inicio = fim = mes
    faixas.append((inicio, fim))
    return ", ".join(
        formatar_mes(a) if a == b else f"{formatar_mes(a)}..{formatar_mes(b)}" for a, b in faixas
    )


def nome_arquivo(mes: date) -> str:
    """Nome do arquivo da TLC, ex.: 'yellow_tripdata_2024-01.parquet'."""
    return f"yellow_tripdata_{formatar_mes(mes)}.parquet"


def tabela_bronze(mes: date) -> str:
    """Nome da tabela mensal no bronze, ex.: 'yellow_trips_202401'."""
    return f"yellow_trips_{mes.year:04d}{mes.month:02d}"


def url_origem(mes: date) -> str:
    """URL pública do Parquet do mês na CDN da TLC."""
    return f"{TLC_BASE_URL}/{nome_arquivo(mes)}"
