import re
from collections.abc import Callable
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]

_COLUNA_DDL = re.compile(r"^\s+([A-Za-z_][A-Za-z0-9_]*)\s+([A-Z][A-Z0-9]*)", re.M)


def ler_colunas_ddl(caminho_relativo: str) -> list[tuple[str, str]]:
    """(nome, tipo) das colunas do CREATE TABLE de um arquivo em transformations/.

    O tipo é só a primeira palavra (ARRAY<STRUCT<...>> vira 'ARRAY').
    """
    texto = (RAIZ / caminho_relativo).read_text(encoding="utf-8")
    inicio = re.search(r"^CREATE TABLE", texto, re.M).start()  # ignora menções em comentários
    corpo = texto[texto.index("(", inicio) + 1 : texto.index("\n)", inicio)]
    return _COLUNA_DDL.findall(corpo)


@pytest.fixture
def colunas_ddl() -> Callable[[str], list[tuple[str, str]]]:
    return ler_colunas_ddl
