import re
from collections.abc import Callable
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]

_COLUNA_DDL = re.compile(r"^\s+([A-Za-z_][A-Za-z0-9_]*)\s+([A-Z][A-Z0-9]*)", re.M)
_ULTIMO_NOME = re.compile(r"(\w+)$")


def ler_colunas_ddl(caminho_relativo: str) -> list[tuple[str, str]]:
    """(nome, tipo) das colunas do CREATE TABLE de um arquivo em transformations/.

    O tipo é só a primeira palavra (ARRAY<STRUCT<...>> vira 'ARRAY').
    """
    texto = (RAIZ / caminho_relativo).read_text(encoding="utf-8")
    inicio = re.search(r"^CREATE (?:OR REPLACE )?TABLE", texto, re.M).start()  # ignora menções em comentários
    corpo = texto[texto.index("(", inicio) + 1 : texto.index("\n)", inicio)]
    return _COLUNA_DDL.findall(corpo)


def colunas_saida(sql: str) -> list[str]:
    """Nomes das colunas do SELECT mais externo (o último do arquivo).

    Supõe um item por linha, terminando no alias (`expr AS nome`) ou no próprio nome.
    """
    inicio = sql.rindex("\nSELECT\n") + len("\nSELECT\n")
    lista = sql[inicio : sql.index("\nFROM ", inicio)]
    linhas = (linha.split("--")[0].strip().rstrip(",") for linha in lista.splitlines())
    return [_ULTIMO_NOME.search(linha).group(1) for linha in linhas if linha]


@pytest.fixture
def colunas_ddl() -> Callable[[str], list[tuple[str, str]]]:
    return ler_colunas_ddl


@pytest.fixture
def colunas_select() -> Callable[[str], list[str]]:
    return colunas_saida
