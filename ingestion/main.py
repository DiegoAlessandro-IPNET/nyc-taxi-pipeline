"""Ingestão Yellow Taxi: TLC -> Cloud Storage (raw/) -> BigQuery (bronze -> silver).

Uso:
    python -m ingestion.main --start 2024-01 --end 2024-01 --skip-bigquery [--dry-run]

Sem --start/--end, processa o mês M-2 (a TLC publica com ~2 meses de atraso).
Aceita meses de 2011-01 em diante; 2009 e 2010 são recusados (outro layout).
Configuração pelas variáveis de ambiente de ingestion/config.py.
Sai com código 1 se algum mês falhar (mês indisponível não é falha).
"""

from __future__ import annotations

import argparse
import logging
import sys
import tempfile
import uuid
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
from google.cloud import storage

from ingestion.cli import arg_mes, configurar_logging
from ingestion.config import Config, ConfiguracaoInvalida
from ingestion.download import baixar
from ingestion.gcs import CAMINHO_ZONAS, caminho_raw, enviar, uri_gcs
from ingestion.log import ResultadoMes, Status, agora
from ingestion.meses import (
    URL_ZONAS,
    MesForaDoEscopo,
    MesIndisponivel,
    formatar_mes,
    iterar_meses,
    nome_arquivo,
    somar_meses,
    tabela_bronze,
    url_origem,
    validar_escopo,
)

logger = logging.getLogger("ingestion")

ATRASO_PUBLICACAO_MESES = 2


@dataclass(frozen=True)
class Contexto:
    config: Config
    execucao_id: str
    pasta: Path
    cliente_gcs: storage.Client


# ---------------------------------------------------------------- etapas


def enviar_zonas(ctx: Contexto) -> None:
    """Baixa o CSV de zonas e grava em raw/taxi_zone_lookup/ (sobrescreve)."""
    local = ctx.pasta / Path(CAMINHO_ZONAS).name
    try:
        baixar(URL_ZONAS, local)
        enviar(local, ctx.config.bucket, CAMINHO_ZONAS, ctx.cliente_gcs)
    finally:
        local.unlink(missing_ok=True)


def processar_mes(mes: date, ctx: Contexto) -> ResultadoMes:
    """Baixa o Parquet do mês, valida o rodapé e grava no GCS. Nunca levanta exceção."""
    resultado = ResultadoMes(execucao_id=ctx.execucao_id, mes_referencia=mes, inicio=agora())
    local = ctx.pasta / nome_arquivo(mes)
    try:
        baixar(url_origem(mes), local)
        resultado.linhas_arquivo = pq.read_metadata(local).num_rows  # também valida o Parquet
        enviar(local, ctx.config.bucket, caminho_raw(mes), ctx.cliente_gcs)
        resultado.status = Status.SUCESSO
    except MesIndisponivel:
        logger.warning("%s: indisponível na TLC (403/404)", formatar_mes(mes))
        resultado.status = Status.INDISPONIVEL
    except Exception as erro:  # um mês com problema não interrompe os demais
        logger.exception("%s: falha", formatar_mes(mes))
        resultado.registrar_falha(erro)
    finally:
        resultado.fim = agora()
        local.unlink(missing_ok=True)  # no Cloud Run, o disco local ocupa memória
    return resultado


def descrever_plano(meses: list[date], config: Config) -> None:
    """--dry-run: só lista o que seria feito, sem rede, GCS ou BigQuery."""
    logger.info("[dry-run] zonas: %s -> %s", URL_ZONAS, uri_gcs(config.bucket, CAMINHO_ZONAS))
    for mes in meses:
        logger.info(
            "[dry-run] %s: %s -> %s -> %s.%s.%s",
            formatar_mes(mes), url_origem(mes), uri_gcs(config.bucket, caminho_raw(mes)),
            config.projeto, config.dataset_bronze, tabela_bronze(mes),
        )


# ---------------------------------------------------------------- CLI


def _parse_args(argv: list[str] | None, hoje: date) -> tuple[argparse.Namespace, list[date]]:
    parser = argparse.ArgumentParser(prog="python -m ingestion.main", description=__doc__.split("\n")[0])
    parser.add_argument("--start", type=arg_mes, help="primeiro mês (AAAA-MM)")
    parser.add_argument("--end", type=arg_mes, help="último mês, inclusivo (AAAA-MM)")
    parser.add_argument("--dry-run", action="store_true", help="só lista o que faria")
    parser.add_argument(
        "--skip-bigquery", action="store_true", help="só baixa e grava no GCS (sem bronze/silver)"
    )
    args = parser.parse_args(argv)

    if (args.start is None) != (args.end is None):
        parser.error("informe --start e --end juntos (ou nenhum, para o mês M-2)")
    if args.start is None:
        args.start = args.end = somar_meses(hoje, -ATRASO_PUBLICACAO_MESES)
    if args.start > args.end:
        parser.error("--start deve ser anterior ou igual a --end")
    try:
        validar_escopo(args.start)  # o intervalo inteiro é recusado, sem cortar em silêncio
    except MesForaDoEscopo as erro:
        parser.error(str(erro))
    if not args.skip_bigquery and not args.dry_run:
        parser.error("a carga no BigQuery ainda não foi implementada: use --skip-bigquery")
    return args, list(iterar_meses(args.start, args.end))


def main(argv: list[str] | None = None, hoje: date | None = None) -> int:
    args, meses = _parse_args(argv, hoje or date.today())
    configurar_logging()
    try:
        config = Config.do_ambiente()
    except ConfiguracaoInvalida as erro:
        logger.error("%s", erro)
        return 1

    if args.dry_run:
        descrever_plano(meses, config)
        return 0

    execucao_id = str(uuid.uuid4())
    logger.info("execução %s: %d mês(es), %s..%s", execucao_id, len(meses), formatar_mes(meses[0]), formatar_mes(meses[-1]))
    with tempfile.TemporaryDirectory(prefix="nyc-taxi-") as pasta:
        ctx = Contexto(config, execucao_id, Path(pasta), storage.Client(project=config.projeto))
        try:
            enviar_zonas(ctx)
        except Exception:
            logger.exception("falha ao baixar/enviar o CSV de zonas; execução interrompida")
            return 1
        resultados = [processar_mes(mes, ctx) for mes in meses]

    for r in resultados:
        logger.info(
            "%s: %s (linhas_arquivo=%s)%s", formatar_mes(r.mes_referencia), r.status,
            r.linhas_arquivo, f" {r.mensagem_erro}" if r.mensagem_erro else "",
        )
    return 1 if any(r.status is Status.FALHA for r in resultados) else 0


if __name__ == "__main__":
    sys.exit(main())
