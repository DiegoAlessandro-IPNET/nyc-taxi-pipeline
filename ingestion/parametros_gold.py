"""Parâmetros do gold: período lido da silver e limites da regra de corrida válida.

Fonte única dos placeholders ${gold_*} e ${regra_*} dos arquivos SQL (ingestion/sql.py
os preenche junto com ${project}, ${bronze}, ${silver} e ${gold}). São usados pelo
SQL do gold (transformations/gold/) e pelas consultas de referência na silver
(transformations/queries/silver/), que o teste compara com as consultas no gold.

Para mudar um limite ou o período: editar PARAMETROS_GOLD, reconstruir o gold e
atualizar docs/schema/gold_agg_corridas_dia.md. A silver não precisa ser reprocessada.

Regra de corrida válida (do enunciado; só as questões que a pedem usam): a corrida é válida se
  1. distância: trip_distance > regra_distancia_minima
  2. valor:     total_amount > regra_valor_minimo
  3. ordem:     dropoff > pickup
  4. duração:   dropoff - pickup entre regra_duracao_min_segundos e regra_duracao_max_segundos, inclusive
  5. origem:    PULocationID entre regra_location_id_min e regra_location_id_max, inclusive
  6. destino:   DOLocationID entre regra_location_id_min e regra_location_id_max, inclusive
Valor NULL numa condição conta como falha.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from datetime import date

Parametro = date | int | float

PARAMETROS_GOLD: dict[str, Parametro] = {
    # Período da entrega: meses (mes_referencia) da silver lidos pelo gold, inclusivos.
    "gold_mes_inicio": date(2022, 1, 1),
    "gold_mes_fim": date(2022, 12, 1),
    # Regra de corrida válida (do enunciado).
    "regra_distancia_minima": 0,  # milhas: válida se trip_distance > 0
    "regra_valor_minimo": 0,  # USD: válida se total_amount > 0
    "regra_duracao_min_segundos": 60,  # válida se 60 s <= dropoff - pickup <= 10800 s (3 h)
    "regra_duracao_max_segundos": 10800,
    "regra_location_id_min": 1,  # válida se PU/DOLocationID entre 1 e 263
    "regra_location_id_max": 263,  # 264 = Unknown, 265 = Outside of NYC
}

_MESES = ("gold_mes_inicio", "gold_mes_fim")
_INTEIROS = (
    "regra_duracao_min_segundos", "regra_duracao_max_segundos", "regra_location_id_min", "regra_location_id_max"
)
_NUMEROS = ("regra_distancia_minima", "regra_valor_minimo")


class ParametrosInvalidos(ValueError):
    """PARAMETROS_GOLD com chave faltando, tipo errado ou faixa invertida."""


def _validar(parametros: Mapping[str, Parametro]) -> None:
    esperadas = {*_MESES, *_INTEIROS, *_NUMEROS}
    if set(parametros) != esperadas:
        faltando, sobrando = esperadas - set(parametros), set(parametros) - esperadas
        raise ParametrosInvalidos(f"chaves faltando: {sorted(faltando)}; sobrando: {sorted(sobrando)}")
    for chave in _MESES:
        valor = parametros[chave]
        if not isinstance(valor, date) or valor.day != 1:
            raise ParametrosInvalidos(f"{chave} deve ser o 1º dia de um mês (date), não {valor!r}")
    for chave in _INTEIROS + _NUMEROS:
        valor = parametros[chave]
        tipos = int if chave in _INTEIROS else (int, float)
        # bool é subclasse de int: recusar explicitamente
        if isinstance(valor, bool) or not isinstance(valor, tipos) or not math.isfinite(valor):
            raise ParametrosInvalidos(f"{chave} deve ser {'inteiro' if chave in _INTEIROS else 'número'}, não {valor!r}")
    if parametros["gold_mes_inicio"] > parametros["gold_mes_fim"]:
        raise ParametrosInvalidos("gold_mes_inicio depois de gold_mes_fim")
    if parametros["regra_location_id_min"] > parametros["regra_location_id_max"]:
        raise ParametrosInvalidos("regra_location_id_min maior que regra_location_id_max")
    if not 0 <= parametros["regra_duracao_min_segundos"] <= parametros["regra_duracao_max_segundos"]:
        raise ParametrosInvalidos("duração: esperado 0 <= regra_duracao_min_segundos <= regra_duracao_max_segundos")


def valores_sql(parametros: Mapping[str, Parametro] = PARAMETROS_GOLD) -> dict[str, str]:
    """Texto de cada placeholder: datas em ISO (o SQL escreve DATE '...'), números como literais.

    ${gold_parametros} é um resumo (hash) dos demais, gravado como label da tabela do gold.
    """
    _validar(parametros)
    valores = {
        chave: valor.isoformat() if isinstance(valor, date) else repr(valor) for chave, valor in parametros.items()
    }
    resumo = hashlib.sha256(json.dumps(valores, sort_keys=True).encode()).hexdigest()[:12]
    return {**valores, "gold_parametros": resumo}


def valores_sql_de_um_mes(mes: date) -> dict[str, str]:
    """valores_sql() com o período reduzido a um mês: conferência barata antes do período inteiro.

    Só a CLI ingestion.sql (--gold-mes) e o teste no BigQuery (GOLD_MES) usam; o pipeline
    monta sempre o período de PARAMETROS_GOLD.
    """
    return valores_sql({**PARAMETROS_GOLD, "gold_mes_inicio": mes, "gold_mes_fim": mes})
