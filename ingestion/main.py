"""Ingestão Yellow Taxi: TLC -> Cloud Storage (raw/) -> BigQuery (bronze -> silver -> gold).

Uso:
    python -m ingestion.main --start 2022-01 --end 2022-12 [--gold-completo | --skip-gold] [--skip-transform]
    python -m ingestion.main --start 2024-01 --end 2024-01 --skip-bigquery [--dry-run]

Sem --start/--end, processa o mês M-2 (a TLC publica com ~2 meses de atraso).
Aceita meses de 2011-01 em diante; 2009 e 2010 são recusados (outro layout).
Configuração pelas variáveis de ambiente de ingestion/config.py.

Para cada mês: baixa, valida o rodapé, grava no GCS, grava a linha do catálogo
(MERGE), carrega o bronze (WRITE_TRUNCATE; se o mês tem colunas vazias, por uma cópia sem
elas como tipo `null`, ver copia_carga), refaz a partição do mês na silver e
grava 1 linha em bronze.log_execucoes (também em falha). No fim, troca no gold só os
meses que deram certo (DELETE + INSERT); com --gold-completo, reconstrói a tabela inteira
a partir da silver (1ª montagem, ou mudança de regra ou de schema). Se o gold mudou,
refaz em seguida as tabelas de consumo (Q2, Q3, Q4 e Q6), que leem só o gold. O catálogo do
BigQuery precisa ter sido semeado antes (python -m ingestion.bigquery_load --semear-catalogo).

Com MOTOR_TRANSFORMACAO=dataform (ingestion/dataform.py), a silver, o gold e o consumo saem
do Dataform: o job carrega o bronze de todos os meses e, no fim, roda uma invocação do
Dataform com os meses que deram certo; depois conta a silver de cada mês e grava o log.

Sai com código 1 se algum mês falhar, se o log não for gravado ou se o gold falhar
(mês indisponível não é falha).
"""

from __future__ import annotations

import argparse
import logging
import sys
import tempfile
import uuid
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
from google.cloud import bigquery, storage

from ingestion import bigquery_load as bq
from ingestion import dataform as df
from ingestion.cli import arg_mes, configurar_logging
from ingestion.config import Config, ConfiguracaoInvalida
from ingestion.copia_carga import colunas_vazias, gravar_copia
from ingestion.download import baixar
from ingestion.gcs import CAMINHO_ZONAS, apagar, caminho_carga, caminho_raw, enviar, uri_gcs
from ingestion.gold_sql import TABELAS_CONSUMO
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
from ingestion.schema_catalog import EntradaCatalogo, entrada_do_schema
from ingestion.silver_sql import gerar_sql_silver

logger = logging.getLogger("ingestion")

ATRASO_PUBLICACAO_MESES = 2


class CatalogoVazio(RuntimeError):
    """bronze.catalogo_schemas sem linhas: as versões recomeçariam em v1."""


class ContagemDivergente(RuntimeError):
    """O número de linhas mudou entre duas etapas do mesmo mês."""


@dataclass(frozen=True)
class Contexto:
    config: Config
    execucao_id: str
    pasta: Path
    cliente_gcs: storage.Client
    cliente_bq: bigquery.Client | None = None  # None com --skip-bigquery
    skip_transform: bool = False
    versoes: dict[str, str] = field(default_factory=dict)  # hash -> versão, do catálogo
    config_dataform: df.ConfigDataform | None = None  # só com MOTOR_TRANSFORMACAO=dataform
    entradas: dict[date, EntradaCatalogo] = field(default_factory=dict)  # mês -> catálogo, para o Dataform

    @property
    def usa_dataform(self) -> bool:
        """Silver, gold e consumo pelo Dataform, no fim da execução."""
        return self.config_dataform is not None and self.cliente_bq is not None and not self.skip_transform


# ---------------------------------------------------------------- etapas


def enviar_zonas(ctx: Contexto) -> None:
    """Baixa o CSV de zonas e grava em raw/taxi_zone_lookup/ (sobrescreve)."""
    local = ctx.pasta / Path(CAMINHO_ZONAS).name
    try:
        baixar(URL_ZONAS, local)
        enviar(local, ctx.config.bucket, CAMINHO_ZONAS, ctx.cliente_gcs)
    finally:
        local.unlink(missing_ok=True)


def preparar(ctx: Contexto) -> None:
    """Antes dos meses: versões do catálogo e zonas (GCS e, se for o caso, bronze)."""
    if ctx.cliente_bq is not None:
        ctx.versoes.update(bq.versoes_conhecidas(ctx.cliente_bq, ctx.config))
        if not ctx.versoes:
            raise CatalogoVazio(
                "bronze.catalogo_schemas está vazio: rode antes python -m ingestion.bigquery_load --semear-catalogo"
            )
    enviar_zonas(ctx)
    if ctx.cliente_bq is not None:
        bq.carregar_zonas(ctx.cliente_bq, ctx.config)


def _conferir(etapa: str, linhas: int, anterior: str, esperado: int | None) -> None:
    if linhas != esperado:
        raise ContagemDivergente(f"linhas_{etapa}={linhas} diferente de linhas_{anterior}={esperado}")


def enviar_copia_de_carga(local: Path, mes: date, vazias: tuple[str, ...], ctx: Contexto) -> str:
    """Grava no GCS a cópia do Parquet sem colunas de tipo `null` e devolve o caminho dela."""
    logger.info("%s: colunas vazias sem tipo (%s); bronze carregado por uma cópia com INT32", formatar_mes(mes), ", ".join(vazias))
    copia = local.with_name(f"carga_{local.name}")
    try:
        gravar_copia(local, copia)
        enviar(copia, ctx.config.bucket, caminho_carga(mes), ctx.cliente_gcs)
    finally:
        copia.unlink(missing_ok=True)
    return caminho_carga(mes)


def apagar_copia_de_carga(caminho: str, ctx: Contexto) -> None:
    """A cópia é temporária: se não sair, fica um aviso e o mês não falha (a próxima carga a sobrescreve)."""
    try:
        apagar(ctx.config.bucket, caminho, ctx.cliente_gcs)
    except Exception as erro:
        logger.warning("%s não foi apagado: %r", uri_gcs(ctx.config.bucket, caminho), erro)


def carregar_no_bigquery(entrada: EntradaCatalogo, resultado: ResultadoMes, ctx: Contexto, caminho: str) -> None:
    """Catálogo -> bronze (do objeto `caminho`) -> silver do mês, conferindo as contagens entre as etapas."""
    cliente, config, mes = ctx.cliente_bq, ctx.config, entrada.mes_referencia
    bq.gravar_catalogo(cliente, config, [entrada])
    resultado.linhas_bronze = bq.carregar_bronze(cliente, config, mes, caminho)
    _conferir("bronze", resultado.linhas_bronze, "arquivo", resultado.linhas_arquivo)
    if ctx.skip_transform:
        return
    gerado = gerar_sql_silver(entrada)
    for aviso in gerado.avisos:
        logger.warning("%s: %s", formatar_mes(mes), aviso)
    resultado.registrar_avisos(gerado.avisos)  # antes da silver: ficam no log mesmo se ela falhar
    if ctx.usa_dataform:
        ctx.entradas[mes] = entrada  # a silver sai do Dataform, no fim (transformar_com_dataform)
        return
    bq.transformar_silver(cliente, config, gerado.sql, mes)
    contar_e_conferir_silver(resultado, ctx)


def contar_e_conferir_silver(resultado: ResultadoMes, ctx: Contexto) -> None:
    mes = resultado.mes_referencia
    resultado.linhas_silver, resultado.linhas_descartadas = bq.contar_silver(ctx.cliente_bq, ctx.config, mes)
    _conferir("silver", resultado.linhas_silver, "bronze", resultado.linhas_bronze)


def processar_mes(mes: date, ctx: Contexto) -> ResultadoMes:
    """Baixa o Parquet do mês, valida o rodapé, grava no GCS e carrega no BigQuery.

    Nunca levanta exceção: o problema fica no ResultadoMes (status FALHA).
    """
    resultado = ResultadoMes(execucao_id=ctx.execucao_id, mes_referencia=mes, inicio=agora())
    local = ctx.pasta / nome_arquivo(mes)
    copia = None
    try:
        baixar(url_origem(mes), local)
        metadados = pq.read_metadata(local)  # também valida o Parquet
        resultado.linhas_arquivo = metadados.num_rows
        enviar(local, ctx.config.bucket, caminho_raw(mes), ctx.cliente_gcs)
        schema = metadados.schema.to_arrow_schema()  # o mesmo rodapé que o catálogo lê
        if ctx.cliente_bq is not None and (vazias := colunas_vazias(schema)):
            copia = enviar_copia_de_carga(local, mes, vazias, ctx)
        local.unlink(missing_ok=True)  # no Cloud Run, o disco local ocupa memória
        if ctx.cliente_bq is not None:
            entrada = entrada_do_schema(mes, schema, metadados.num_rows, ctx.versoes)
            carregar_no_bigquery(entrada, resultado, ctx, copia or caminho_raw(mes))
        resultado.status = Status.SUCESSO
    except MesIndisponivel:
        logger.warning("%s: indisponível na TLC (403/404)", formatar_mes(mes))
        resultado.status = Status.INDISPONIVEL
    except Exception as erro:  # um mês com problema não interrompe os demais
        logger.exception("%s: falha", formatar_mes(mes))
        resultado.registrar_falha(erro)
    finally:
        resultado.fim = agora()
        local.unlink(missing_ok=True)
        if copia is not None:
            apagar_copia_de_carga(copia, ctx)
    return resultado


def registrar_log(ctx: Contexto, resultado: ResultadoMes) -> bool:
    """Grava a linha do mês em bronze.log_execucoes; False se não conseguir."""
    try:
        bq.gravar_log(ctx.cliente_bq, ctx.config, resultado)
        return True
    except Exception:
        logger.exception("%s: falha ao gravar o log de execução", formatar_mes(resultado.mes_referencia))
        return False


def atualizar_gold(ctx: Contexto, resultados: list[ResultadoMes], completo: bool) -> bool:
    """Gold e, se ele mudou, tabelas de consumo, no fim da execução; False se algo falhar.

    Um mês com FALHA não é trocado: o gold continua com a versão anterior dele.
    """
    carregados = [r.mes_referencia for r in resultados if r.status is Status.SUCESSO]
    if not carregados:
        return True
    try:
        if completo:
            bq.reconstruir_gold(ctx.cliente_bq, ctx.config)
        else:
            bq.atualizar_gold(ctx.cliente_bq, ctx.config, carregados)
        bq.atualizar_consumo(ctx.cliente_bq, ctx.config)
        return True
    except bq.GoldIncompativel as erro:
        logger.error("gold não atualizado: %s", erro)
    except Exception:
        logger.exception("falha ao atualizar o gold ou as tabelas de consumo")
    return False


def transformar_com_dataform(ctx: Contexto, resultados: list[ResultadoMes], com_gold: bool, completo: bool) -> bool:
    """Silver dos meses que deram certo, gold e consumo numa invocação do Dataform.

    Depois, conta a silver de cada mês e confere com o bronze, como no caminho Python. Um mês
    cuja ação da silver falhou fica com FALHA; se a invocação inteira falhou (compilação,
    tempo), todos os meses dela ficam com FALHA. Devolve False se o gold ou o consumo falharam.
    """
    carregados = [r for r in resultados if r.status is Status.SUCESSO and r.mes_referencia in ctx.entradas]
    if not carregados:
        return True
    vars_compilacao = df.variaveis(
        ctx.config, [ctx.entradas[r.mes_referencia] for r in carregados], gold_completo=completo and com_gold
    )
    falha_geral: Exception | None = None
    falhas_por_acao: dict[str, str] = {}
    try:
        df.executar(
            ctx.config, ctx.config_dataform, vars_compilacao, df.tags(com_gold=com_gold), cliente_bq=ctx.cliente_bq
        )
    except df.FalhaDataform as erro:
        logger.error("dataform: %s", erro)
        falhas_por_acao = erro.acoes
        falha_geral = None if erro.acoes else erro
    except Exception as erro:
        logger.exception("dataform: falha ao executar")
        falha_geral = erro

    for resultado in carregados:
        acao = df.nome_acao_silver(resultado.mes_referencia)
        if falha_geral is not None:
            resultado.registrar_falha(falha_geral)
        elif acao in falhas_por_acao:
            resultado.registrar_falha(df.FalhaDataform(f"{acao}: {falhas_por_acao[acao]}"))
        else:
            try:
                contar_e_conferir_silver(resultado, ctx)
            except Exception as erro:
                logger.exception("%s: falha ao conferir a silver", formatar_mes(resultado.mes_referencia))
                resultado.registrar_falha(erro)
        resultado.fim = agora()
    return falha_geral is None and not falhas_por_acao


def descrever_plano(
    meses: list[date], config: Config, args: argparse.Namespace, dataform: df.ConfigDataform | None = None
) -> None:
    """--dry-run: só lista o que seria feito, sem rede, GCS ou BigQuery."""
    logger.info("[dry-run] zonas: %s -> %s", URL_ZONAS, uri_gcs(config.bucket, CAMINHO_ZONAS))
    for mes in meses:
        destinos = [url_origem(mes), uri_gcs(config.bucket, caminho_raw(mes))]
        if not args.skip_bigquery:
            destinos.append(f"{config.projeto}.{config.dataset_bronze}.{tabela_bronze(mes)} (+ catálogo)")
            if not args.skip_transform:
                pelo = " pelo Dataform, no fim" if dataform else ""
                destinos.append(f"{config.projeto}.{config.dataset_silver}.yellow_trips (partição do mês{pelo})")
        logger.info("[dry-run] %s: %s", formatar_mes(mes), " -> ".join(destinos))
    if dataform and not (args.skip_bigquery or args.skip_transform):
        logger.info("[dry-run] no fim: uma invocação do Dataform (%s), tags %s", dataform.repositorio,
                    ", ".join(df.tags(com_gold=_monta_gold(args))))
    if _monta_gold(args):
        como = f"DELETE + INSERT de {', '.join(map(formatar_mes, meses))}"
        if args.gold_completo:
            como = "CREATE OR REPLACE da tabela inteira"
        logger.info("[dry-run] no fim: %s.%s.agg_corridas_dia (%s)", config.projeto, config.dataset_gold, como)
        logger.info("[dry-run] depois: consumo (CREATE OR REPLACE): %s", ", ".join(TABELAS_CONSUMO))


def _monta_gold(args: argparse.Namespace) -> bool:
    return not (args.skip_bigquery or args.skip_transform or args.skip_gold)


# ---------------------------------------------------------------- CLI


def _parse_args(argv: list[str] | None, hoje: date) -> tuple[argparse.Namespace, list[date]]:
    parser = argparse.ArgumentParser(prog="python -m ingestion.main", description=__doc__.split("\n")[0])
    parser.add_argument("--start", type=arg_mes, help="primeiro mês (AAAA-MM)")
    parser.add_argument("--end", type=arg_mes, help="último mês, inclusivo (AAAA-MM)")
    parser.add_argument("--dry-run", action="store_true", help="só lista o que faria")
    parser.add_argument(
        "--skip-bigquery", action="store_true", help="só baixa e grava no GCS (sem bronze/silver/gold)"
    )
    parser.add_argument(
        "--skip-transform", action="store_true", help="carrega bronze e catálogo, sem silver nem gold"
    )
    parser.add_argument("--skip-gold", action="store_true", help="não atualiza o gold nem o consumo no fim")
    parser.add_argument(
        "--gold-completo", action="store_true",
        help="reconstrói o gold inteiro no fim, em vez de trocar só os meses carregados",
    )
    args = parser.parse_args(argv)
    if args.gold_completo and not _monta_gold(args):
        parser.error("--gold-completo não combina com --skip-gold, --skip-transform ou --skip-bigquery")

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
    return args, list(iterar_meses(args.start, args.end))


def _resumir(resultados: list[ResultadoMes]) -> None:
    for r in resultados:
        logger.info(
            "%s: %s (arquivo=%s, bronze=%s, silver=%s, descartadas=%s)%s%s",
            formatar_mes(r.mes_referencia), r.status, r.linhas_arquivo, r.linhas_bronze,
            r.linhas_silver, r.linhas_descartadas,
            f" erro: {r.mensagem_erro}" if r.mensagem_erro else "",
            f" avisos: {r.avisos}" if r.avisos else "",
        )


def main(argv: list[str] | None = None, hoje: date | None = None) -> int:
    args, meses = _parse_args(argv, hoje or date.today())
    configurar_logging()
    try:
        config = Config.do_ambiente()
        config_dataform = df.ConfigDataform.do_ambiente() if df.motor() == df.MOTOR_DATAFORM else None
    except ConfiguracaoInvalida as erro:
        logger.error("%s", erro)
        return 1

    if args.dry_run:
        descrever_plano(meses, config, args, config_dataform)
        return 0

    execucao_id = str(uuid.uuid4())
    logger.info("execução %s: %d mês(es), %s..%s", execucao_id, len(meses), formatar_mes(meses[0]), formatar_mes(meses[-1]))
    cliente_bq = None if args.skip_bigquery else bigquery.Client(project=config.projeto, location=config.localizacao)
    log_ok = True
    with tempfile.TemporaryDirectory(prefix="nyc-taxi-") as pasta:
        ctx = Contexto(
            config, execucao_id, Path(pasta), storage.Client(project=config.projeto), cliente_bq, args.skip_transform,
            config_dataform=config_dataform,
        )
        try:
            preparar(ctx)
        except CatalogoVazio as erro:
            logger.error("%s", erro)
            return 1
        except Exception:
            logger.exception("falha ao preparar a execução (catálogo ou zonas); execução interrompida")
            return 1
        resultados = []
        for mes in meses:
            resultado = processar_mes(mes, ctx)
            resultados.append(resultado)
            if cliente_bq is not None and not ctx.usa_dataform:
                log_ok = registrar_log(ctx, resultado) and log_ok

    gold_ok = True
    if ctx.usa_dataform:
        gold_ok = transformar_com_dataform(ctx, resultados, not args.skip_gold, args.gold_completo)
        for resultado in resultados:  # o log espera a silver do Dataform
            log_ok = registrar_log(ctx, resultado) and log_ok
    elif _monta_gold(args):
        gold_ok = atualizar_gold(ctx, resultados, args.gold_completo)

    _resumir(resultados)
    falhou = any(r.status is Status.FALHA for r in resultados)
    return 1 if falhou or not log_ok or not gold_ok else 0


if __name__ == "__main__":
    sys.exit(main())
