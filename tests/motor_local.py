"""Executa localmente (DuckDB) os SQL de transformations/, traduzidos do dialeto do BigQuery (sqlglot).

É o SQL do repositório, sem cópia: o gold, a carga incremental, as tabelas de consumo, as
consultas e as referências na silver. Não substitui o dry-run no BigQuery (sintaxe e tipos
são conferidos lá), mas confere os números sem acesso ao GCP.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import sqlglot

from ingestion.gold_sql import NOME_GOLD, TABELAS_CONSUMO, gerar_sql_incremental, sql_completo, sql_consumo
from ingestion.parametros_gold import valores_periodo
from ingestion.sql import renderizar

RAIZ = Path(__file__).resolve().parents[1]
QUERIES = RAIZ / "transformations/queries"
CONSULTAS = sorted(p.name for p in QUERIES.glob("q*.sql"))
VALORES = {"project": "p", "bronze": "b", "silver": "s", "gold": "g"}
# Somas FLOAT64 feitas em ordens diferentes diferem nos últimos dígitos.
TOLERANCIA_RELATIVA = 1e-9

Linhas = list[tuple[Any, ...]]

# Só as colunas da silver que o gold lê.
COLUNAS_SILVER = """
  mes_referencia DATE, pickup_datetime TIMESTAMP, dropoff_datetime TIMESTAMP, payment_type BIGINT,
  pu_location_id BIGINT, do_location_id BIGINT, do_borough VARCHAR, do_zone VARCHAR,
  total_amount DOUBLE, trip_distance DOUBLE"""


class MotorLocal:
    def __init__(self, pasta_temporaria: Path, banco: Path | None = None):
        """Tabelas em memória ou, com `banco`, num arquivo (para os meses grandes da TLC)."""
        self.con = duckdb.connect()
        self.con.execute("SET memory_limit = '1200MB'")
        self.con.execute("SET threads = 4")
        self.con.execute(f"SET temp_directory = '{pasta_temporaria}'")
        self.con.execute(f"ATTACH '{banco or ':memory:'}' AS p")
        self.con.execute("CREATE SCHEMA p.b")
        self.con.execute("CREATE SCHEMA p.s")
        self.con.execute("CREATE SCHEMA p.g")

    def rodar(self, sql: str, extra: Mapping[str, str] | None = None) -> Linhas:
        """Roda uma instrução com placeholders e devolve as linhas."""
        [traduzido] = sqlglot.transpile(renderizar(sql, {**VALORES, **(extra or {})}), read="bigquery", write="duckdb")
        return self.con.execute(traduzido).fetchall()

    def criar(self, tabela: str, sql: str) -> None:
        """CREATE ... AS do arquivo: o DuckDB recebe só o SELECT (sem lista de colunas e OPTIONS)."""
        self.rodar(f"CREATE OR REPLACE TABLE `${{project}}.${{gold}}.{tabela}` AS\n" + sql.split("\nAS\n", 1)[1])

    def montar_gold_completo(self) -> None:
        self.criar(NOME_GOLD, sql_completo())

    def atualizar_gold(self, meses: Iterable[date]) -> None:
        """A carga incremental do gold (sem o bloco de transação, que é do BigQuery)."""
        self.trocar(gerar_sql_incremental(meses))

    def trocar(self, sql: str) -> None:
        """Roda o DELETE e o INSERT de um script com transação (silver ou gold incremental)."""
        self.rodar(re.search(r"DELETE FROM.+?;", sql, re.S).group())
        self.rodar(re.search(r"INSERT INTO.+?;\n", sql, re.S).group())

    def montar_consumo(self) -> None:
        for tabela in TABELAS_CONSUMO:
            self.criar(tabela, sql_consumo(tabela))

    def consulta(self, nome: str, inicio: date, fim: date, *, silver: bool = False) -> Linhas:
        """Consulta obrigatória (nas tabelas de consumo ou direto na silver) nos meses inicio..fim."""
        pasta = QUERIES / "silver" if silver else QUERIES
        return self.rodar((pasta / nome).read_text(encoding="utf-8"), valores_periodo(inicio, fim))

    def respostas(self, inicio: date, fim: date, *, silver: bool = False) -> dict[str, Linhas]:
        return {nome: self.consulta(nome, inicio, fim, silver=silver) for nome in CONSULTAS}


def _mesmo_valor(a: Any, b: Any) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        return a is not None and b is not None and math.isclose(a, b, rel_tol=TOLERANCIA_RELATIVA)
    return a == b


def mesmas_linhas(a: Linhas, b: Linhas) -> bool:
    """Mesmas linhas na mesma ordem; decimais com tolerância relativa de 1e-9."""
    return len(a) == len(b) and all(
        len(x) == len(y) and all(map(_mesmo_valor, x, y)) for x, y in zip(a, b, strict=True)
    )
