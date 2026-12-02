"""Regra de corrida válida do gold e período das consultas.

Fonte única dos placeholders ${regra_*}, ${gold_parametros} e ${consulta_*} dos arquivos SQL
(ingestion/sql.py os preenche junto com ${project}, ${bronze}, ${silver} e ${gold}):
  - PARAMETROS_GOLD (${regra_*}): usados pelo SQL do gold (transformations/gold/) e pelas
    consultas de referência na silver (transformations/queries/silver/);
  - PARAMETROS_CONSULTA (${consulta_*}): só as consultas de transformations/queries/ usam.
    O gold e as tabelas de consumo não têm filtro de período: aceitam qualquer mês carregado,
    e quem escolhe o período é o Looker. O padrão é o da apresentação (2022).

Para mudar um limite da regra: editar PARAMETROS_GOLD, reconstruir o gold (--gold-completo) e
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
from datetime import date, timedelta

from ingestion.meses import somar_meses

Parametro = int | float

PARAMETROS_GOLD: dict[str, Parametro] = {
    "regra_distancia_minima": 0,  # milhas: válida se trip_distance > 0
    "regra_valor_minimo": 0,  # USD: válida se total_amount > 0
    "regra_duracao_min_segundos": 60,  # válida se 60 s <= dropoff - pickup <= 10800 s (3 h)
    "regra_duracao_max_segundos": 10800,
    "regra_location_id_min": 1,  # válida se PU/DOLocationID entre 1 e 263
    "regra_location_id_max": 263,  # 264 = Unknown, 265 = Outside of NYC
}

# Período (inclusivo) e dia da Q2 nas consultas de transformations/queries/. Não entram no gold.
PARAMETROS_CONSULTA: dict[str, date] = {
    "consulta_inicio": date(2022, 1, 1),
    "consulta_fim": date(2022, 12, 31),
    "consulta_dia": date(2022, 1, 15),
}

_INTEIROS = (
    "regra_duracao_min_segundos", "regra_duracao_max_segundos", "regra_location_id_min", "regra_location_id_max"
)
_NUMEROS = ("regra_distancia_minima", "regra_valor_minimo")


class ParametrosInvalidos(ValueError):
    """PARAMETROS_GOLD com chave faltando, tipo errado ou faixa invertida."""


def _validar(parametros: Mapping[str, Parametro]) -> None:
    esperadas = {*_INTEIROS, *_NUMEROS}
    if set(parametros) != esperadas:
        faltando, sobrando = esperadas - set(parametros), set(parametros) - esperadas
        raise ParametrosInvalidos(f"chaves faltando: {sorted(faltando)}; sobrando: {sorted(sobrando)}")
    for chave in _INTEIROS + _NUMEROS:
        valor = parametros[chave]
        tipos = int if chave in _INTEIROS else (int, float)
        # bool é subclasse de int: recusar explicitamente
        if isinstance(valor, bool) or not isinstance(valor, tipos) or not math.isfinite(valor):
            raise ParametrosInvalidos(f"{chave} deve ser {'inteiro' if chave in _INTEIROS else 'número'}, não {valor!r}")
    if parametros["regra_location_id_min"] > parametros["regra_location_id_max"]:
        raise ParametrosInvalidos("regra_location_id_min maior que regra_location_id_max")
    if not 0 <= parametros["regra_duracao_min_segundos"] <= parametros["regra_duracao_max_segundos"]:
        raise ParametrosInvalidos("duração: esperado 0 <= regra_duracao_min_segundos <= regra_duracao_max_segundos")


def valores_sql(parametros: Mapping[str, Parametro] = PARAMETROS_GOLD) -> dict[str, str]:
    """Texto de cada placeholder: números como literais, datas em ISO (o SQL escreve DATE '...').

    ${gold_parametros} é um resumo (hash) da regra, gravado como label da tabela do gold. O
    período das consultas não entra no resumo: ele não muda o que está no gold.
    """
    _validar(parametros)
    regra = {chave: repr(valor) for chave, valor in parametros.items()}
    resumo = hashlib.sha256(json.dumps(regra, sort_keys=True).encode()).hexdigest()[:12]
    consulta = {chave: valor.isoformat() for chave, valor in PARAMETROS_CONSULTA.items()}
    return {**regra, "gold_parametros": resumo, **consulta}


def valores_periodo(inicio: date, fim: date) -> dict[str, str]:
    """${consulta_inicio} e ${consulta_fim} para os meses de `inicio` a `fim`, inteiros e inclusivos."""
    if inicio > fim:
        raise ParametrosInvalidos("período: início depois do fim")
    primeiro, ultimo = inicio.replace(day=1), somar_meses(fim, 1) - timedelta(days=1)
    return {"consulta_inicio": primeiro.isoformat(), "consulta_fim": ultimo.isoformat()}
