"""Download dos arquivos da TLC para disco local, com novas tentativas.

O arquivo é gravado primeiro como `<nome>.parcial` e só ganha o nome final quando
o download termina; um download interrompido nunca fica com o nome final. Corpo
menor que o Content-Length levanta ChunkedEncodingError (urllib3 2) e é repetido.

Um 403/404 só vira MesIndisponivel se o arquivo de controle da CDN responder 200;
se ele também falhar, a CDN está bloqueando o IP e o erro é OrigemBloqueada.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

import requests

from ingestion.meses import STATUS_INDISPONIVEL, URL_CONTROLE, USER_AGENT, MesIndisponivel, OrigemBloqueada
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


def origem_acessivel(url_controle: str | None = None) -> bool:
    """True se o arquivo de controle da CDN (por padrão, URL_CONTROLE) responde 200."""
    url = url_controle or URL_CONTROLE
    try:
        resposta = requests.head(
            url, headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT_S, allow_redirects=True
        )
    except requests.RequestException as erro:
        logger.warning("arquivo de controle %s inacessível: %r", url, erro)
        return False
    return resposta.status_code == 200


def confirmar_indisponivel(url: str) -> None:
    """Chamar depois de um 403/404 em `url`: levanta OrigemBloqueada se o controle também falhar."""
    if not origem_acessivel():
        raise OrigemBloqueada(
            f"{url} respondeu 403/404 e o arquivo de controle ({URL_CONTROLE}) também falhou: "
            "provável bloqueio da CDN da TLC por excesso de requisições; tente de novo em alguns minutos"
        )


def baixar(url: str, destino: Path) -> int:
    """Baixa `url` para `destino` e devolve o número de bytes.

    Levanta MesIndisponivel em 403/404 (mês não publicado) ou OrigemBloqueada se o
    arquivo de controle também falhar. Repete (retry.repetir) em falha de rede,
    download incompleto, 429 e 5xx; outros erros HTTP sobem na hora.
    """
    destino.parent.mkdir(parents=True, exist_ok=True)
    inicio = time.monotonic()
    with requests.Session() as http:
        http.headers["User-Agent"] = USER_AGENT
        try:
            total = repetir(lambda: _baixar_uma_vez(url, destino, http), _eh_transitorio, url)
        except MesIndisponivel:
            confirmar_indisponivel(url)
            raise
    logger.info("baixado %s (%.1f MB em %.1fs)", url, total / 1e6, time.monotonic() - inicio)
    return total
