"""Testes do download contra um servidor HTTP local (sem acesso à internet)."""

import http.server
import threading
from collections import Counter

import pytest
import requests

from ingestion import download as dl
from ingestion import retry
from ingestion.meses import MesIndisponivel, OrigemBloqueada

CONTEUDO = b"PAR1" + b"x" * 3000


class _Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802 (nome exigido pelo http.server)
        caminho = self.path.lstrip("/")
        self.server.contagem[caminho] += 1
        if caminho == "ok":
            self._responder(200, CONTEUDO)
        elif caminho == "nao_publicado":
            self._responder(403)
        elif caminho == "erro_400":
            self._responder(400)
        elif caminho == "sempre_500":
            self._responder(500)
        elif caminho == "instavel":  # 503 nas 2 primeiras tentativas
            self._responder(503 if self.server.contagem[caminho] <= 2 else 200, CONTEUDO)
        elif caminho == "incompleto":  # promete 3004 bytes e manda 1000
            self.send_response(200)
            self.send_header("Content-Length", str(len(CONTEUDO)))
            self.end_headers()
            self.wfile.write(CONTEUDO[:1000])
            self.close_connection = True

    def do_HEAD(self):  # noqa: N802 (usado pelo arquivo de controle)
        caminho = self.path.lstrip("/")
        self.server.contagem[f"HEAD {caminho}"] += 1
        self.send_response(200 if caminho == "ok" else 403)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _responder(self, status: int, corpo: bytes = b"") -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(corpo)))
        self.end_headers()
        self.wfile.write(corpo)

    def log_message(self, *args):  # silencia o log do servidor
        pass


@pytest.fixture
def servidor():
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    srv.contagem = Counter()
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv, f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


@pytest.fixture(autouse=True)
def sem_espera(monkeypatch):
    monkeypatch.setattr(retry, "ESPERA_INICIAL_S", 0)


@pytest.fixture(autouse=True)
def controle_fora_da_internet(monkeypatch):
    # o arquivo de controle nunca é a CDN real nos testes; porta 9 recusa a conexão
    monkeypatch.setattr(dl, "URL_CONTROLE", "http://127.0.0.1:9/controle")


def _sobras(pasta):
    return sorted(p.name for p in pasta.iterdir())


def test_baixa_arquivo(servidor, tmp_path):
    _, base = servidor
    assert dl.baixar(f"{base}/ok", tmp_path / "a.parquet") == len(CONTEUDO)
    assert (tmp_path / "a.parquet").read_bytes() == CONTEUDO
    assert _sobras(tmp_path) == ["a.parquet"]


def test_403_vira_mes_indisponivel(servidor, tmp_path, monkeypatch):
    srv, base = servidor
    monkeypatch.setattr(dl, "URL_CONTROLE", f"{base}/ok")
    with pytest.raises(MesIndisponivel):
        dl.baixar(f"{base}/nao_publicado", tmp_path / "a.parquet")
    assert srv.contagem["nao_publicado"] == 1
    assert _sobras(tmp_path) == []


def test_503_temporario_tenta_de_novo(servidor, tmp_path):
    srv, base = servidor
    dl.baixar(f"{base}/instavel", tmp_path / "a.parquet")
    assert (tmp_path / "a.parquet").read_bytes() == CONTEUDO
    assert srv.contagem["instavel"] == 3


def test_500_permanente_desiste_depois_das_tentativas(servidor, tmp_path):
    srv, base = servidor
    with pytest.raises(requests.HTTPError):
        dl.baixar(f"{base}/sempre_500", tmp_path / "a.parquet")
    assert srv.contagem["sempre_500"] == retry.TENTATIVAS


def test_400_nao_tenta_de_novo(servidor, tmp_path):
    srv, base = servidor
    with pytest.raises(requests.HTTPError):
        dl.baixar(f"{base}/erro_400", tmp_path / "a.parquet")
    assert srv.contagem["erro_400"] == 1


def test_download_incompleto_nao_deixa_arquivo(servidor, tmp_path):
    srv, base = servidor
    with pytest.raises(requests.exceptions.ChunkedEncodingError):  # urllib3 2 confere o Content-Length
        dl.baixar(f"{base}/incompleto", tmp_path / "a.parquet")
    assert srv.contagem["incompleto"] == retry.TENTATIVAS
    assert _sobras(tmp_path) == []


def test_403_com_controle_recusado_vira_origem_bloqueada(servidor, tmp_path, monkeypatch):
    srv, base = servidor
    monkeypatch.setattr(dl, "URL_CONTROLE", f"{base}/nao_publicado")  # a CDN recusa tudo
    with pytest.raises(OrigemBloqueada, match="bloqueio"):
        dl.baixar(f"{base}/nao_publicado", tmp_path / "a.parquet")
    assert srv.contagem["HEAD nao_publicado"] == 1
    assert _sobras(tmp_path) == []


def test_origem_acessivel(servidor):
    _, base = servidor
    assert dl.origem_acessivel(f"{base}/ok") is True
    assert dl.origem_acessivel(f"{base}/nao_publicado") is False
    assert dl.origem_acessivel("http://127.0.0.1:9/controle") is False  # conexão recusada
