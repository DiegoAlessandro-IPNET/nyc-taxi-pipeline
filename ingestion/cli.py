"""Utilidades comuns das linhas de comando (python -m ingestion.*)."""

from __future__ import annotations

import argparse
import logging
from datetime import date

from ingestion.meses import parse_mes

FORMATO_LOG = "%(asctime)s %(levelname)s %(name)s %(message)s"


def arg_mes(texto: str) -> date:
    """Tipo do argparse para 'AAAA-MM', mantendo a mensagem de erro do parse_mes."""
    try:
        return parse_mes(texto)
    except ValueError as erro:
        raise argparse.ArgumentTypeError(str(erro)) from erro


def configurar_logging() -> None:
    """Log em stderr (o stdout fica livre para saídas como o SQL gerado)."""
    logging.basicConfig(level=logging.INFO, format=FORMATO_LOG)
