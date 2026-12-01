"""Download dos arquivos da TLC para disco local, com novas tentativas.

O arquivo é gravado primeiro como `<nome>.parcial` e só ganha o nome final quando
o download termina; um download interrompido nunca fica com o nome final. Corpo
menor que o Content-Length levanta ChunkedEncodingError (urllib3 2) e é repetido.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

import requests

from ingestion.meses import STATUS_INDISPONIVEL, USER_AGENT, MesIndisponivel
from ingestion.retry import repetir

logger = logging.getLogger(__name__)

TIMEOUT_S = (10, 60)  # (conexão, espera entre blocos)
BLOCO_BYTES = 1024 * 1024
STATUS_TRANSITORIOS = frozenset({429, 500, 502, 503, 504})
_ERROS_DE_REDE = (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError)


def _eh_transitorio(erro: Exception) -> bool:
    if isinstance(erro, requests.HTTPError):
        return erro.response is not None and erro.response.status_code in STATUS_TRANSITORIOS
    return isinstance(erro, _ERROS_DE_REDE)


def _baixar_uma_vez(url: str, destino: Path, http: requests.Session) -> int:
    parcial = destino.with_name(destino.name + ".parcial")
    total = 0
    try:
        with http.get(url, stream=True, timeout=TIMEOUT_S) as resposta:
            if resposta.status_code in STATUS_INDISPONIVEL:
                raise MesIndisponivel(url)
            resposta.raise_for_status()
            with parcial.open("wb") as arquivo:
                for bloco in resposta.iter_content(BLOCO_BYTES):
                    arquivo.write(bloco)
                    total += len(bloco)
        parcial.replace(destino)
    finally:
        parcial.unlink(missing_ok=True)
    return total


def baixar(url: str, destino: Path) -> int:
    """Baixa `url` para `destino` e devolve o número de bytes.

    Levanta MesIndisponivel em 403/404. Repete (retry.repetir) em falha de rede,
    download incompleto, 429 e 5xx; outros erros HTTP sobem na hora.
    """
    destino.parent.mkdir(parents=True, exist_ok=True)
    inicio = time.monotonic()
    with requests.Session() as http:
        http.headers["User-Agent"] = USER_AGENT
        total = repetir(lambda: _baixar_uma_vez(url, destino, http), _eh_transitorio, url)
    logger.info("baixado %s (%.1f MB em %.1fs)", url, total / 1e6, time.monotonic() - inicio)
    return total
