"""Resultado de cada mês processado: o que vai para bronze.log_execucoes.

Os campos de ResultadoMes são os mesmos da tabela (um teste garante). A gravação
no BigQuery entra junto com a carga do bronze.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from enum import StrEnum

TAMANHO_MAXIMO_ERRO = 2000


class Status(StrEnum):
    SUCESSO = "SUCESSO"
    FALHA = "FALHA"
    INDISPONIVEL = "INDISPONIVEL"


def agora() -> datetime:
    return datetime.now(timezone.utc)


def descrever_erro(erro: BaseException) -> str:
    """Texto curto do erro para o log de execução e os relatórios."""
    return f"{type(erro).__name__}: {erro}"


@dataclass
class ResultadoMes:
    execucao_id: str
    mes_referencia: date
    inicio: datetime
    fim: datetime | None = None
    status: Status | None = None
    linhas_arquivo: int | None = None
    linhas_bronze: int | None = None
    linhas_silver: int | None = None
    linhas_descartadas: int | None = None
    mensagem_erro: str | None = None

    def registrar_falha(self, erro: BaseException) -> None:
        self.status = Status.FALHA
        self.mensagem_erro = descrever_erro(erro)[:TAMANHO_MAXIMO_ERRO]
