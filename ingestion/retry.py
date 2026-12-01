"""Novas tentativas com espera exponencial, para os acessos à rede (download e catálogo)."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable

logger = logging.getLogger(__name__)

TENTATIVAS = 3
ESPERA_INICIAL_S = 2.0


def repetir[T](funcao: Callable[[], T], eh_transitorio: Callable[[Exception], bool], descricao: str) -> T:
    """Chama `funcao` até TENTATIVAS vezes; só tenta de novo se `eh_transitorio(erro)`."""
    for tentativa in range(1, TENTATIVAS):
        try:
            return funcao()
        except Exception as erro:
            if not eh_transitorio(erro):
                raise
            espera = ESPERA_INICIAL_S * 2 ** (tentativa - 1)
            logger.warning(
                "falha em %s (tentativa %d/%d): %r; nova tentativa em %.0fs",
                descricao, tentativa, TENTATIVAS, erro, espera,
            )
            time.sleep(espera)
    return funcao()
